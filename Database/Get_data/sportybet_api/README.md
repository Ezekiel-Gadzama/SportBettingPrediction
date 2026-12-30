# `Database.Get_data.sportybet_api` — Chrome-free SportyBet API layer

This package is the home of the Chrome-free SportyBet code: HTTP API clients,
the live-odds websocket, match-list helpers, the API live snapshot runner,
Sportradar LMT ("gismo") helpers, the betting client, and the external line-up
context chain.

No Selenium/Chrome is needed for the live runner, the socket, the match lists,
the gismo helpers or the betting client. Only the external line-up loaders
(`sofascore_loader`, `fbref_loader`, `fotmob_loader`, `cloudflare_utils`) and
`lmt_api.save_lmt_api` still use a browser driver.

New code should import from this package. The old `Database.Get_data.<module>`
paths are kept as thin re-export shims (see "Backward compatibility" below).

## Modules

| Module | Responsibility | Main classes / functions |
| --- | --- | --- |
| `api_data.py` | factsCenter REST snapshots + direct Sportradar gismo calls; map API payloads to the same flat CSV column names the DOM scraper produces | `factscenter_event`, `gismo`, `get_gismo_token`, `parse_event_markets`, `parse_stats`, `parse_timeline`, `parse_lineups`, `fetch_live_snapshot`, `flatten_snapshot` |
| `odds_socket.py` | SportyBet live-odds push over Engine.IO v3 / socket.io v2 websocket (the page's own GROUP subscription) | `SportyBetSocket` (`subscribe_match`, `updates`, `odds_batches`, `run`, `close`), `odds_topic_from_event`, `parse_market_body`, `market_key_of`, `iter_match_odds`, `run_match` |
| `live_matches.py` | Live football list from `factsCenter/commonThumbnailEvents`, filtering, coverage flags and live detail URLs | `get_live_football_matches`, `is_srl`, `has_lmt_coverage`, `has_tracker_stats`, `build_match_url`, `pick_next_live_match` |
| `upcoming_matches.py` | Pre-match football list from `factsCenter/pcUpcomingEvents` (paginated, optional time window / raw markets) and pre-match URLs | `get_upcoming_football_matches`, `pick_earliest_upcoming`, `build_upcoming_match_url` |
| `live_runner.py` | End-to-end API-only live match recorder (factsCenter once + gismo polling + socket odds), writes the long-format snapshot/events CSV | `ApiLiveScraper`, `_OddsThread`, `parse_match_id`, `generate_team_id`, `main` |
| `betting.py` | Authenticated SportyBet Nigeria API client: login, balance, bet history/outcomes, cash-out quotes/submission, single-bet placement | `SportyBetClient`, `SportyBetError`, `SportyBetOrderError`, `BetInfo`, `BetSelectionInfo`, `BetDetailInfo`, `CashoutHistoryEntry`, `CashoutQuote`, `parse_bet`, `parse_bets`, `parse_bet_detail` |
| `lmt_api.py` | Save the signed Sportradar gismo JSON payloads already loaded by the browser page | `save_lmt_api` |
| `lmt_api_parse.py` | Turn the saved gismo JSON payloads into flat CSV files | `parse_lmt_api`, `parse_timeline_events`, `parse_ball_coordinates`, `parse_situation_series` |
| `external_context.py` | External line-up context hierarchy and static-footer upgrade loop | `fetch_external_context`, `rewrite_static_footer`, `upgrade_static_footer`, `HIERARCHY`, `_LOADER_SPEC` |
| `sofascore_loader.py` | Sofascore line-ups / formations / average positions / shotmap / substitutions via a dedicated headless Chrome tab on CDP port 9345 | `load_external_lineups`, `refresh_sofascore_session`, `ensure_sofascore_chrome` |
| `fbref_loader.py` | FBref fallback loader (currently returns `{}` while Cloudflare blocks it) | `load_fbref_lineups` |
| `fotmob_loader.py` | FotMob fallback loader via the match page's `__NEXT_DATA__` in the same Chrome | `load_fotmob_lineups`, `find_fotmob_match` |
| `whoscored_loader.py` | Placeholder for the paid WhoScored source (highest priority when configured) | `load_whoscored_lineups` |
| `cloudflare_utils.py` | Shared Cloudflare interstitial detection / wait / reload helpers for the browser loaders | `challenge_present`, `wait_for_clear`, `goto_with_clear`, `try_clear` |

`__init__.py` exposes a small convenience API lazily (`SportyBetSocket`,
`SportyBetClient`, `ApiLiveScraper`, `get_live_football_matches`,
`pick_next_live_match`, `get_upcoming_football_matches`, `fetch_live_snapshot`,
`factscenter_event`, `gismo`, `parse_lmt_api`, `fetch_external_context`, ...).
Nothing is imported until a name is first accessed, so importing the package
stays light and does not require every optional dependency.

### Typical imports

```python
from Database.Get_data.sportybet_api import api_data, live_matches
from Database.Get_data.sportybet_api.odds_socket import SportyBetSocket
from Database.Get_data.sportybet_api.betting import SportyBetClient
from Database.Get_data.sportybet_api.upcoming_matches import get_upcoming_football_matches
```

## Data flow — API live runner

`ApiLiveScraper` (in `live_runner.py`) records one live football match without a browser:

1. **Start** — `factsCenter/event` is called **once**. It supplies teams, the
   initial clock/score and a full initial market snapshot (seeded into the odds
   state so the first rows already have odds). This endpoint is rate-limited;
   it is not polled.
2. **Gismo token** — `api_data.get_gismo_token()` obtains the signed Sportradar
   LMT token (cached; bound to the SportyBet referer).
3. **Initial gismo payloads** — `match_info`, `match_timeline`,
   `match_detailsextended`, `stats_match_situation`, `stats_match_form`,
   `match_markets`, `match_lineup`, `match_squads`, plus team last-x / head-to-head
   and line-up parsing. These give the static footer and the first derived stats.
4. **Gismo polling** — direct calls to the same Sportradar endpoints the page's
   tracker widget uses:
   - `match_timelinedelta` every ~4 s (events, situation, ball target),
   - `match_info` every ~5 s (clock status, score),
   - `match_detailsextended` every ~11 s (team stats),
   - `stats_match_situation` every ~11 s (attack/dangerous series),
   - `match_markets` every ~8 s (win-probability proxy),
   - `stats_match_form` every ~45 s (recent form refresh).
5. **Socket odds** — in parallel, `_OddsThread` runs `SportyBetSocket`, subscribes
   to the match's live odds topic (plus status topics) and writes every parsed
   market update into the shared `markets` dict. This is the page's own
   change-driven push channel (~1–2 s behind the exchange timestamp), so odds
   are **not** polled through factsCenter.
6. **Write loop (~1 s tick)** — build one flat row from the clock, score, stats,
   situation, latest event, ball target, win probabilities, form and the current
   odds (with implied probabilities), append it to the snapshot CSV; append any
   newly seen timeline events to the events CSV.
7. **Finish** — on match end / `KeyboardInterrupt` / `--max-seconds`, close the
   socket and append the `# STATIC CONTEXT (per match)` footer block to the
   snapshot CSV (form, recent form, win probabilities, H2H, lineups/formations,
   final score, final clock, `match_finished`).

`api_data.fetch_live_snapshot()` is a separate on-demand REST snapshot (factsCenter
once + gismo), returned as one dict; `flatten_snapshot()` turns it into flat
CSV-like columns. It is handy for one-off inspection, not for high-frequency
polling.

`live_matches.has_lmt_coverage(match)` is the coverage gate: only
`live_source == "BET_RADAR"` matches have the Sportradar match tracker.
`has_tracker_stats(match)` additionally checks gismo
`match_info.match.coverage.hasstats` (skips "Match Not Covered" /
limited `cornersonly` matches). `upcoming_matches` applies `is_srl` to drop
simulated/SRL events by default.

## Running the API live scraper (CLI)

From the project root, with the project venv:

```powershell
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.live_runner 72759612
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.live_runner "https://www.sportybet.com/ng/sport/football/live/.../sr:match:72759612/" --max-seconds 120
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.live_runner 72759612 --no-socket     # gismo only, no odds
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.live_runner 72759612 --out-dir Database\Data\pipeline_api
```

Options: positional `match` (numeric match id or a SportyBet URL containing
`sr:match:<id>`), `--max-seconds`, `--tick` (default 1.0), `--out-dir`,
`--no-socket`, `--no-stop-on-finish`, `--quiet`.

The old command still works and forwards to the same runner:

```powershell
venv\Scripts\python.exe -m Database.Get_data.api_live_scraper 72759612
```

Other CLIs:

```powershell
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.upcoming_matches      # next-hour upcoming list
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.odds_socket 72759612 --seconds 120
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.api_data 75186258
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.lmt_api_parse 72942654
venv\Scripts\python.exe -m Database.Get_data.sportybet_api.betting --help       # read-only helper flags
```

The full pre-match → kickoff → FT orchestrator `run_full_pipeline.py`
(project root) uses `upcoming_matches`, the gismo coverage gate and launches
`live_runner` for the API mode.

## Output locations

| What | Where |
| --- | --- |
| API live snapshot rows (long format, plus the `# STATIC CONTEXT (per match)` footer) | `Database/Data/api_live/football_live_api_long_format_0_<UTC stamp>.csv` (default `out_dir`; override with `--out-dir`) |
| API live timeline events | `Database/Data/api_live/football_live_api_events_long_format_0_<UTC stamp>.csv` |
| Raw saved gismo JSON endpoints | `Database/Data/lmt_api/<match_id>/<endpoint>.json` (`lmt_api.save_lmt_api`) |
| Parsed gismo CSVs | `<api_dir>/match_timeline_enriched.csv`, `ball_coordinates.csv`, `situation_series.csv` (`lmt_api_parse.parse_lmt_api`; same folder by default) |
| Gismo token cache | `_probe/api_parity/gismo_token.json` (legacy cache path, unchanged by the refactor) |
| Pipeline runs (API mode) | `Database/Data/pipeline_api/` with run summaries in `Database/Data/pipeline_runs/` |

`lmt_api` / `lmt_api_parse` are normally triggered by the browser scraper
(`scrape_live_match.py`) after a match; their paths are computed from the
package location so they still resolve to the project `Database/Data` folders.

## Betting client notes

`SportyBetClient` reads `SPORTY_PHONE` / `SPORTY_PASSWORD` from the project-root
`.env` (path resolution was adjusted for the new package depth). It reuses a
`curl_cffi` session. Real-money POSTs are possible through `place_bet` and
`cashout_bet(..., dry_run=False)`; `cashout_bet` defaults to `dry_run=True`.
History, outcomes and cash-out quotes are read-only. The module-level `main()`
exposes the small read-only CLI.

## External line-up context

`external_context.fetch_external_context(match_id, home, away)` tries the
hierarchy **whoscored → sofascore → fbref → fotmob → none** and returns the
first loader result that actually contains line-up data, tagging
`lineup_source`. Loaders are resolved from the new module paths in
`_LOADER_SPEC`. `upgrade_static_footer()` retries higher-ranked sources after
the match and rewrites the `# STATIC CONTEXT` block via
`rewrite_static_footer()`. Sofascore/FotMob use the shared cloned-profile
headless Chrome on CDP `127.0.0.1:9345`; `cloudflare_utils` handles the
interstitial wait/reload.

Optional dependencies used across the package: `websocket-client` (odds socket),
`curl_cffi` (HTTP impersonation for match lists and betting), `pycryptodome`
(factsCenter token decryption / order crypto), `python-dotenv` (`.env` loading),
`selenium` (only the browser-backed external loaders / `lmt_api`).

## Backward compatibility

The old module paths remain as thin shims that **explicitly re-export** the old
public and private names from the new modules (plus a module `__getattr__`
fallback for anything else, so e.g. `_connect`, `_api` and `_event_score` still
resolve). They resolve to the same implementation objects, so an old import and
a new import share state.

| Old path (`Database/Get_data/`) | New path (`Database/Get_data/sportybet_api/`) | Old `python -m` CLI |
| --- | --- | --- |
| `api_data.py` | `api_data.py` | forwarded (`main`) |
| `sportybet_socket.py` | `odds_socket.py` | forwarded (`_cli`) |
| `api_live_scraper.py` | `live_runner.py` | forwarded (`main`) |
| `live_list.py` | `live_matches.py` | no CLI block originally |
| `upcoming_list.py` | `upcoming_matches.py` | forwarded (`main`) |
| `sportybet_bet.py` | `betting.py` | forwarded (`main`) |
| `lmt_api.py` | `lmt_api.py` | no CLI block originally |
| `lmt_api_parse.py` | `lmt_api_parse.py` | forwarded (`main`) |
| `external_context.py` | `external_context.py` | — |
| `cloudflare_utils.py` | `cloudflare_utils.py` | — |
| `sofascore_loader.py` | `sofascore_loader.py` | — |
| `fbref_loader.py` | `fbref_loader.py` | — |
| `fotmob_loader.py` | `fotmob_loader.py` | — |
| `whoscored_loader.py` | `whoscored_loader.py` | — |

Existing imports such as `from Database.Get_data import api_data`,
`from Database.Get_data.live_list import pick_next_live_match` or
`from Database.Get_data.sportybet_bet import SportyBetClient` keep working
unchanged. New code should use the package paths. The old modules no longer
contain implementations; edit only files under `sportybet_api/`.

The in-repo callers updated to the new paths: `scrape_live_match.py`,
`apply_external_context_to_footer.py`, `run_full_pipeline.py`,
`_test_sofascore_loader.py`, `_test_sofascore_live.py`. `_probe_*.py` scratch
files were intentionally left untouched (their old imports still work through
the shims).
