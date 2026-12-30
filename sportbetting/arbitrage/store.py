"""Persist arbitrage opportunities for long-run site-set analysis."""
from __future__ import annotations

import json
from pathlib import Path

import duckdb

from sportbetting.core.models import ArbitrageOpportunity

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DB = ROOT / "Database" / "Data" / "arbitrage" / "opportunities.duckdb"

_SCHEMA = """
create table if not exists arb_opportunities (
    id bigint primary key,
    sr_match_id varchar,
    home varchar,
    away varchar,
    start_ts_ms bigint,
    is_live boolean,
    board_key varchar,
    market_type varchar,
    specifier_json varchar,
    profit_pct double,
    implied_sum double,
    detected_at double,
    duration_sec double,
    books_json varchar,
    legs_json varchar
);
create index if not exists idx_arb_detected on arb_opportunities(detected_at);
create index if not exists idx_arb_profit on arb_opportunities(profit_pct);
"""

# migration for pre-existing tables that lack the newer columns
_MIGRATIONS = [
    "alter table arb_opportunities add column if not exists start_ts_ms bigint;",
    "alter table arb_opportunities add column if not exists is_live boolean;",
    "alter table arb_opportunities add column if not exists duration_sec double;",
]


class OpportunityStore:
    def __init__(self, path: Path | None = None):
        self.path = Path(path or DEFAULT_DB)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(self.path))
        self.con.execute(_SCHEMA)
        for stmt in _MIGRATIONS:
            try:
                self.con.execute(stmt)
            except Exception:
                pass
        self._next_id = int(
            self.con.execute("select coalesce(max(id), 0) from arb_opportunities").fetchone()[0]
        ) + 1

    def insert(self, opp: ArbitrageOpportunity) -> int:
        row = opp.to_row()
        rid = self._next_id
        self._next_id += 1
        self.con.execute(
            """
            insert into arb_opportunities
            (id, sr_match_id, home, away, start_ts_ms, is_live, board_key, market_type,
             specifier_json, profit_pct, implied_sum, detected_at, duration_sec,
             books_json, legs_json)
            values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, null, ?, ?)
            """,
            [
                rid,
                row["sr_match_id"],
                row["home"],
                row["away"],
                row["start_ts_ms"],
                bool(row.get("is_live", False)),
                row["board_key"],
                row["market_type"],
                row["specifier_json"],
                row["profit_pct"],
                row["implied_sum"],
                row["detected_at"],
                row["books_json"],
                row["legs_json"],
            ],
        )
        return rid

    def update_duration(self, sr_match_id: str, board_key: str, duration_sec: float) -> None:
        """Set the observed lifetime once an arb has disappeared."""
        self.con.execute(
            "update arb_opportunities set duration_sec = ? "
            "where sr_match_id = ? and board_key = ?",
            [float(duration_sec), sr_match_id, board_key],
        )

    def insert_many(self, opps: list[ArbitrageOpportunity]) -> int:
        n = 0
        for o in opps:
            self.insert(o)
            n += 1
        return n

    def count(self) -> int:
        return int(self.con.execute("select count(*) from arb_opportunities").fetchone()[0])

    def load_rows(self, *, since_ts: float | None = None, min_duration_sec: float | None = None) -> list[dict]:
        cols = ("id, sr_match_id, board_key, market_type, profit_pct, "
                "detected_at, books_json, start_ts_ms, duration_sec")
        where = ""
        params: list = []
        if since_ts is not None:
            where += " where detected_at >= ?"
            params.append(since_ts)
        if min_duration_sec is not None:
            where += (" and " if where else " where ") + \
                     "(duration_sec is null or duration_sec >= ?)"
            params.append(min_duration_sec)
        rows = self.con.execute(
            f"select {cols} from arb_opportunities {where} order by detected_at",
            params,
        ).fetchall()
        out = []
        for r in rows:
            out.append({
                "id": r[0],
                "sr_match_id": r[1],
                "board_key": r[2],
                "market_type": r[3],
                "profit_pct": r[4],
                "detected_at": r[5],
                "books_json": r[6],
                "start_ts_ms": r[7],
                "duration_sec": r[8],
            })
        return out

    def load_books_profits(self) -> list[tuple[frozenset[str], float]]:
        """Aggregate (book set, sum profit_pct) — one count per opportunity."""
        rows = self.con.execute(
            "select books_json, profit_pct from arb_opportunities"
        ).fetchall()
        acc: dict[frozenset[str], float] = {}
        for books_json, profit in rows:
            try:
                books = frozenset(json.loads(books_json))
            except json.JSONDecodeError:
                continue
            acc[books] = acc.get(books, 0.0) + float(profit)
        return sorted(acc.items(), key=lambda x: -x[1])

    def close(self):
        self.con.close()