# Arbitrage bot

## Goal

**SportyBet = match calendar only** (24h upcoming, `sr:match` ids). Every other book
supplies odds for those fixtures. Arbs use the **best price per outcome on any books**
(SportyBet optional on each opportunity).

Track **fixed-outcome** markets, detect \(\sum 1/odds < 1\), store sightings, then
pick a **small set of accounts** that maximises **scheduled** profit over your window.

## Data model

## Match identity across books

- **Calendar key**: SportyBet upcoming list → `sr:match:<id>` + team names (+ kickoff).
- **Same id on many books**: SportyBet, Bet9ja, BetKing, N1Bet, MSport (UOF / factsCenter) usually share the **same numeric Sportradar id** when they carry the fixture.
- **Different ids**: 1xBet / MelBet / 22Bet / BetWinner use **Line game ids** (HTML slug + team names). Betano / LivescoreBet / BetPawa often use **internal ids** — resolve by searching their catalog with fuzzy team match and optional kickoff window (`sportbetting/core/event_resolver.py`).
- **Merge rule**: Every feed passes `canonical_event` into board builders so cross-book arbs never split on mismatched `eventId` strings in JSON.

For each event (canonical `sr:match:<id>` from the calendar):

- **Market board** — canonical type (`1x2`, `total_goals`, `double_chance`, …) +
  specifier (`total=2.5`, `hcp=-1`, …)
- **Outcomes** — stable keys (`home`, `draw`, `away`, `over`, `under`, …)
- **Per book** — decimal odds, market/outcome ids, fetch time

Variable markets (correct score, goalscorer, open-ended margins) are **excluded**
in `sportbetting/core/markets.py` so cross-book alignment stays valid.

## Transport priority

1. **WebSocket** (SportyBet `alive-ng`, MSport `wsng`, …)
2. **factsCenter/event** HTTP snapshot (rate-limited on SportyBet — use once per match
   or rely on WS updates)
3. Stub until probed — run `python run_arbitrage_bot.py status`

## Bookmakers (16)

| Book | Feed today | Login for odds? |
|------|------------|-----------------|
| SportyBet | WS + HTTP | No |
| Bet9ja | UOF HTTP (verify hosts) | No |
| BetKing | UOF HTTP (verify hosts) | No |
| Msport | UOF list + status WS | No (full odds topic WIP) |
| BetWay | Score REST only | No for score; odds TBD |
| MozzartBet | Custom liveroom WS | No |
| Betano | Stub (Kaizen) | No (may need London egress) |
| 1xBet / MelBet / BetWinner / 22Bet | Stub (line WS) | **Maybe** — session cookie |
| BetPawa / N1Bet / LivescoreBet | Stub | TBD |
| Blaze | Stub | **Likely yes** for sports |

Tell the agent your credentials only when a probe confirms odds are login-gated.

## 24-hour scanning

```bash
python run_arbitrage_bot.py scan --hours 24          # all upcoming matches in 24h
python run_arbitrage_bot.py watch --duration-hours 72 --poll-seconds 120
```

`watch` re-polls the rolling 24h fixture list and appends every arb sighting to DuckDB.

## Minimum site set (schedule-aware)

Opportunities that **overlap in time** cannot both be taken with **one bankroll**. Lock-up
defaults (see `market_duration.py`): full-match markets **2h**, 1st-half **1h**, etc.

```bash
python run_arbitrage_bot.py analyze --window-hours 24 --max-books 5
python run_arbitrage_bot.py analyze --window-hours 72 --exhaustive --max-books 4
```

Default `--scheduled` maximizes **achievable** profit over the window (non-overlapping
intervals + optional same-match exclusion). Use `--naive` for the old “sum every arb %”.

## Related ML data

Live training DuckDB files store **margin-stripped probabilities**, not decimal odds.
Arbitrage uses **decimal odds** from book APIs/WS directly (`sportbetting/feeds`).