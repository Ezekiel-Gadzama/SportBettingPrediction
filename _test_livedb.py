import os
import sys

sys.path.insert(0, r"C:\Users\Ezekiel\PycharmProjects\SportBettingPrediction")
from Database.Get_data.live_db import LiveDB

db = LiveDB("browser_free", "test123")
db.insert_snapshot({
    "Timestamp": "1", "match_minute": "0", "match_second": "0",
    "match_score_home": 0, "match_score_away": 0,
    "win_prob_home": -1, "win_prob_draw": -1, "win_prob_away": -1,
    "odds_x": 0.5,
})
db.insert_snapshot({
    "Timestamp": "2", "match_minute": "0", "match_second": "1",
    "match_score_home": 0, "match_score_away": 0,
    "win_prob_home": 21, "win_prob_draw": 26, "win_prob_away": 53,
    "odds_x": 0.55,
})
db.insert_meta({"match_id": "test123", "sport": "football", "start_time": "",
                "team_a": "A", "team_b": "B", "country": "X", "league": "Y"})
db.insert_static({"final_score_home": 2, "final_score_away": 1, "match_id": "test123"})
db.insert_event({"name": "Goal", "minute": "10"})
db.close()

import duckdb
c = duckdb.connect(str(db.path), read_only=True)
print("tables:", [r[0] for r in c.execute("show tables").fetchall()])
print("snap rows:", c.execute('select * from "football_live_browser_free"').fetchall())
print("meta:", c.execute('select * from "football_live_meta_browser_free"').fetchall())
print("snap types:", c.execute(
    'select column_name, data_type from information_schema.columns '
    'where table_name=\'football_live_browser_free\'').fetchall())
c.close()
os.remove(str(db.path))
print("OK")
