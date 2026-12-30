"""
Turn the saved Sportradar LMT 'gismo' JSON payloads into flat CSVs.

Input is what ``Database.Get_data.sportybet_api.lmt_api.save_lmt_api(driver, match_id)`` writes::

    Database/Data/lmt_api/<match_id>/match_timeline.json
    Database/Data/lmt_api/<match_id>/stats_match_situation.json
    Database/Data/lmt_api/<match_id>/... (other endpoints, ignored here)

Output (same folder by default)::

    match_timeline_enriched.csv  - one row per match_timeline event, with the
                                   fields the DOM timeline does not expose:
                                   exact seconds, X/Y (0-100) coordinates,
                                   type/team, situation, card, side, head,
                                   is_possible_event, player_name, result, ...
    ball_coordinates.csv         - the 'ballcoordinates' event's coordinate list
    situation_series.csv         - per-minute situation stats:
                                   time, home_attack, home_dangerous, home_safe,
                                   home_attackcount, home_dangerouscount,
                                   home_safecount, away_* (same six), injurytime,
                                   safe, safecount

Usage::

    from Database.Get_data.sportybet_api.lmt_api_parse import parse_lmt_api
    result = parse_lmt_api("72942654")           # default dirs
    # or point at any folder containing the endpoint JSONs:
    result = parse_lmt_api("72942654", api_dir=Path("..."))

    # or parse raw payload dicts (e.g. already-loaded JSON):
    from Database.Get_data.sportybet_api.lmt_api_parse import parse_timeline_events, parse_situation_series
    rows = parse_timeline_events(payload)          # list[dict] with TIMELINE_COLUMNS
    rows = parse_situation_series(payload)         # list[dict] with SITUATION_COLUMNS

CLI:  python -m Database.Get_data.sportybet_api.lmt_api_parse 72942654
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

API_DIR = Path(__file__).resolve().parents[3] / "Database" / "Data" / "lmt_api"

TIMELINE_CSV = "match_timeline_enriched.csv"
BALL_CSV = "ball_coordinates.csv"
SITUATION_CSV = "situation_series.csv"

TIMELINE_COLUMNS = [
    "match_id", "seq", "event_id", "type", "type_id", "name", "team",
    "time", "time_label", "seconds", "injurytime",
    "x", "y", "situation", "card", "side", "sideid", "head",
    "goaltypeid", "positionid", "savetypeid",
    "is_possible_event", "player_name", "result_home", "result_away", "uts",
]

BALL_COLUMNS = ["match_id", "seq", "idx", "team", "x", "y"]

SITUATION_COLUMNS = [
    "match_id", "time", "injurytime", "safe", "safecount",
    "home_attack", "home_dangerous", "home_safe",
    "home_attackcount", "home_dangerouscount", "home_safecount",
    "away_attack", "away_dangerous", "away_safe",
    "away_attackcount", "away_dangerouscount", "away_safecount",
]


# ----------------------------------------------------------------- helpers
def _val(v):
    """Normalise a JSON scalar for csv.DictWriter (None -> '')."""
    if v is None:
        return ""
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, separators=(",", ":"))
    return v


def _doc_data(payload) -> dict:
    """Return doc[0]['data'] of a gismo payload, or {} when absent."""
    if isinstance(payload, dict):
        docs = payload.get("doc")
        if isinstance(docs, list) and docs and isinstance(docs[0], dict):
            data = docs[0].get("data")
            if isinstance(data, dict):
                return data
    return {}


def _load_json(path: Path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"[WARN] lmt_api_parse: cannot read {path}: {e}")
        return None


def _write_csv(path: Path, rows: list, columns: list) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({c: _val(r.get(c)) for c in columns})
    return len(rows)


# ----------------------------------------------------------------- parsers
def parse_timeline_events(payload, match_id: str = "") -> list:
    """match_timeline payload -> one flat dict per event (TIMELINE_COLUMNS)."""
    data = _doc_data(payload)
    events = data.get("events") or []
    out = []
    for seq, e in enumerate(events):
        if not isinstance(e, dict):
            continue
        etype = e.get("type") or ""
        time_ = e.get("time")
        inj = e.get("injurytime")
        if isinstance(time_, (int, float)) and time_ >= 0:
            time_label = f"{int(time_)}'"
            if isinstance(inj, (int, float)) and inj:
                time_label += f"+{int(inj)}"
        else:
            time_label = ""
        player = e.get("player")
        player_name = player.get("name", "") if isinstance(player, dict) else ""
        result = e.get("result") if isinstance(e.get("result"), dict) else {}
        is_possible = 1 if (etype == "possible_event" or e.get("possible_event")) else 0
        out.append({
            "match_id": str(match_id or ""),
            "seq": seq,
            "event_id": e.get("_id", ""),
            "type": etype,
            "type_id": e.get("_typeid", ""),
            "name": e.get("name", ""),
            "team": e.get("team", ""),
            "time": time_,
            "time_label": time_label,
            "seconds": e.get("seconds", ""),
            "injurytime": inj,
            "x": e.get("X", ""),
            "y": e.get("Y", ""),
            "situation": e.get("situation", ""),
            "card": e.get("card", ""),
            "side": e.get("side", ""),
            "sideid": e.get("sideid", ""),
            "head": e.get("head", ""),
            "goaltypeid": e.get("goaltypeid", ""),
            "positionid": e.get("positionid", ""),
            "savetypeid": e.get("savetypeid", ""),
            "is_possible_event": is_possible,
            "player_name": player_name,
            "result_home": result.get("home", ""),
            "result_away": result.get("away", ""),
            "uts": e.get("uts", ""),
        })
    return out


def parse_ball_coordinates(payload, match_id: str = "") -> list:
    """ballcoordinates event -> list of {match_id, seq, idx, team, x, y}."""
    data = _doc_data(payload)
    events = data.get("events") or []
    out = []
    for seq, e in enumerate(events):
        if not isinstance(e, dict):
            continue
        coords = e.get("coordinates")
        if e.get("type") != "ballcoordinates" and not isinstance(coords, list):
            continue
        if not isinstance(coords, list):
            continue
        for idx, p in enumerate(coords):
            if not isinstance(p, dict):
                continue
            out.append({
                "match_id": str(match_id or ""),
                "seq": seq,
                "idx": idx,
                "team": p.get("team", ""),
                "x": p.get("X", p.get("x", "")),
                "y": p.get("Y", p.get("y", "")),
            })
    return out


def parse_situation_series(payload, match_id: str = "") -> list:
    """stats_match_situation payload -> one flat dict per minute (SITUATION_COLUMNS)."""
    data = _doc_data(payload)
    rows = data.get("data") or []
    out = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        home = r.get("home") if isinstance(r.get("home"), dict) else {}
        away = r.get("away") if isinstance(r.get("away"), dict) else {}
        row = {
            "match_id": str(match_id or data.get("matchid", "")),
            "time": r.get("time", ""),
            "injurytime": r.get("injurytime", ""),
            "safe": r.get("safe", ""),
            "safecount": r.get("safecount", ""),
        }
        for side, src in (("home", home), ("away", away)):
            for k in ("attack", "dangerous", "safe", "attackcount", "dangerouscount", "safecount"):
                row[f"{side}_{k}"] = src.get(k, "")
        out.append(row)
    return out


# ----------------------------------------------------------------- driver
def parse_lmt_api(match_id, api_dir=None, out_dir=None, verbose: bool = True) -> dict:
    """Read saved LMT payloads for ``match_id`` and write the three CSVs.

    Returns a summary dict: files, counts, missing endpoints. Never raises on a
    missing/corrupt payload (prints a warning and continues).
    """
    api_dir = Path(api_dir) if api_dir is not None else API_DIR / str(match_id)
    out_dir = Path(out_dir) if out_dir is not None else api_dir
    summary = {"match_id": str(match_id), "api_dir": str(api_dir),
               "files": [], "timeline_events": 0, "ball_coordinates": 0,
               "situation_rows": 0, "missing": []}

    tl_path = api_dir / "match_timeline.json"
    tl_payload = _load_json(tl_path) if tl_path.exists() else None
    if tl_payload is None:
        summary["missing"].append("match_timeline")
    else:
        mid = str(match_id) if match_id else ""
        ev_rows = parse_timeline_events(tl_payload, mid)
        ball_rows = parse_ball_coordinates(tl_payload, mid)
        summary["timeline_events"] = _write_csv(out_dir / TIMELINE_CSV, ev_rows, TIMELINE_COLUMNS)
        summary["ball_coordinates"] = _write_csv(out_dir / BALL_CSV, ball_rows, BALL_COLUMNS)
        summary["files"] += [str(out_dir / TIMELINE_CSV), str(out_dir / BALL_CSV)]

    sit_path = api_dir / "stats_match_situation.json"
    sit_payload = _load_json(sit_path) if sit_path.exists() else None
    if sit_payload is None:
        summary["missing"].append("stats_match_situation")
    else:
        mid = str(match_id) if match_id else ""
        rows = parse_situation_series(sit_payload, mid)
        summary["situation_rows"] = _write_csv(out_dir / SITUATION_CSV, rows, SITUATION_COLUMNS)
        summary["files"].append(str(out_dir / SITUATION_CSV))

    if verbose:
        print(f"[LMT-API-PARSE] match {match_id}: events={summary['timeline_events']} "
              f"ball_coordinates={summary['ball_coordinates']} "
              f"situation_rows={summary['situation_rows']} -> {out_dir}")
        if summary["missing"]:
            print(f"[LMT-API-PARSE] missing endpoints: {summary['missing']}")
    return summary


def main(argv=None):
    """CLI: parse the saved gismo payloads for one match id."""
    import sys

    argv = sys.argv[1:] if argv is None else list(argv)
    if not argv:
        print("usage: python -m Database.Get_data.sportybet_api.lmt_api_parse <match_id> [api_dir]")
    else:
        _dir = argv[1] if len(argv) > 1 else None
        print(parse_lmt_api(argv[0], api_dir=_dir))


if __name__ == "__main__":
    main()
