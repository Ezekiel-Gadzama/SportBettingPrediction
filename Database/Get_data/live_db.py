"""LiveDB: one DuckDB per match with a wide snapshot table + events/static/meta.

DuckDB handles 10k+ columns, ALTER TABLE ADD COLUMN and is columnar /
compressed, so the ~1 Hz wide snapshot rows are cheap.  Writes are buffered
and flushed every FLUSH_SECS so DuckDB sees a batch (fast) instead of one
row at a time.  Dynamic columns are added via ALTER TABLE ... ADD COLUMN,
then a dynamic INSERT.  'N/A' / '' are coerced to NULL and omitted from the
INSERT; every column is nullable by default.
"""
from __future__ import annotations

import math
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "Database" / "Data" / "live_db"

FLUSH_SECS = 60.0


def _q(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def coerce(v):
    """'N/A' / '' -> None; numeric strings -> float; int/float kept; else str."""
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        if isinstance(v, float) and math.isnan(v):
            return None
        return v
    s = str(v).strip()
    if s == "" or s == "N/A" or s == "None":
        return None
    try:
        return float(s)
    except ValueError:
        return s


def _typ(v):
    cv = coerce(v)
    if isinstance(cv, float):
        return "DOUBLE"
    if isinstance(cv, bool):
        return "BOOLEAN"
    if isinstance(cv, int):
        return "BIGINT"
    return "VARCHAR"


class LiveDB:
    """Buffered DuckDB writer for one match.  Writes are serialised by the
    caller (runner_threads.DbWriter runs a single writer thread)."""

    def __init__(self, kind: str, match_id: str):
        self.kind = kind
        self.match_id = str(match_id).split(":")[-1]
        self.snap = f"football_live_{kind}"
        self.events = f"football_live_events_{kind}"
        self.static = f"football_live_static_{kind}"
        self.meta = f"football_live_meta_{kind}"
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        self.path = DATA_DIR / f"football_{kind}_{self.match_id}.duckdb"
        self.con = duckdb.connect(str(self.path))
        self._buf = {self.snap: [], self.events: [], self.static: [], self.meta: []}
        self._next = {self.snap: 1, self.events: 1, self.static: 1, self.meta: 1}
        self._last_flush = time.time()
        self._replace_meta = False
        self._ensure_tables()

    # ------------------------------------------------------------ setup
    def _ensure_tables(self):
        self.con.execute(
            f"create table if not exists {_q(self.snap)} (_row_id BIGINT)")
        self.con.execute(
            f"create table if not exists {_q(self.events)} (_event_id BIGINT)")
        self.con.execute(
            f"create table if not exists {_q(self.static)} (_row_id BIGINT)")
        self.con.execute(
            f"create table if not exists {_q(self.meta)} (_row_id BIGINT)")
        # resume-safe: continue id from the highest existing row (reconnect case)
        for tbl, idcol in ((self.snap, "_row_id"), (self.events, "_event_id"),
                           (self.static, "_row_id"), (self.meta, "_row_id")):
            rr = self.con.execute(
                f"select coalesce(max({_q(idcol)}), 0) from {_q(tbl)}").fetchone()
            if rr and rr[0] is not None and int(rr[0]) >= 0:
                self._next[tbl] = int(rr[0]) + 1

    def columns(self, table: str) -> list[str]:
        return [r[0] for r in self.con.execute(
            "select column_name from information_schema.columns where table_name=?",
            [table]).fetchall()]

    # ------------------------------------------------------------ writes
    def insert_snapshot(self, row):
        self._buf[self.snap].append(row)
        self._maybe_flush()

    def insert_event(self, row):
        self._buf[self.events].append(row)
        self._maybe_flush()

    def insert_meta(self, meta):
        self._buf[self.meta].append(meta)
        self._maybe_flush()

    def replace_meta(self, meta):
        # one row per match: re-insert as id 1.  The old row is only dropped in
        # flush(), right before the replacement is inserted, so a process killed
        # between the two cannot leave the meta table empty (the buffered insert
        # would be lost while an eager delete would already be committed).
        self._replace_meta = True
        self._next[self.meta] = 1
        self._buf[self.meta] = [meta]
        self._maybe_flush()

    def insert_static(self, static):
        self._buf[self.static].append(static)
        self._maybe_flush()

    def _maybe_flush(self):
        if time.time() - self._last_flush >= FLUSH_SECS:
            self.flush()

    # ------------------------------------------------------------ flush
    def flush(self):
        for table, idcol in ((self.snap, "_row_id"), (self.events, "_event_id"),
                             (self.static, "_row_id"), (self.meta, "_row_id")):
            rows = self._buf[table]
            if not rows:
                continue
            try:
                # meta is one row per match: drop the previous row in the same
                # batch that inserts the replacement (see replace_meta).
                if table == self.meta and self._replace_meta:
                    self.con.execute(f"delete from {_q(self.meta)}")
                    self._replace_meta = False
                # union of all keys, in first-seen order; coerce each value
                keys = []
                for r in rows:
                    for k in r:
                        # omit keys whose value is NULL/empty in this row: the
                        # original omitted None from the INSERT, so the column is
                        # only created when at least one row has a real value.
                        if k not in keys and coerce(r.get(k)) is not None:
                            keys.append(k)
                existing = set(self.columns(table))
                for k in keys:
                    if k in existing:
                        continue
                    typ = None
                    for r in rows:
                        cv = coerce(r.get(k))
                        if cv is not None:
                            typ = _typ(cv)
                            break
                    if typ:
                        self.con.execute(
                            f"alter table {_q(table)} add column {_q(k)} {typ}")
                        existing.add(k)
                nid = self._next[table]
                cols = [idcol] + keys
                qcols = ", ".join(_q(c) for c in cols)
                ph = ", ".join("?" for _ in cols)
                params = []
                for r in rows:
                    vals = [nid + len(params)]
                    for k in keys:
                        vals.append(coerce(r.get(k)))
                    params.append(vals)
                self.con.executemany(
                    f"insert into {_q(table)} ({qcols}) values ({ph})", params)
                self._next[table] = nid + len(rows)
                self._buf[table] = []
            except Exception as e:  # noqa: BLE001
                print(f"[LiveDB] flush error ({table}): {repr(e)[:200]}")
        self._last_flush = time.time()

    def close(self):
        try:
            self.flush()
        except Exception as e:  # noqa: BLE001
            print(f"[LiveDB] flush on close: {repr(e)[:160]}")
        finally:
            self.con.close()
