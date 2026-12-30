# Bookmaker endpoints — discovered & wired (as of 2026-12-30)

## Fully wired (browser-free HTTP, verified returning odds)

| Book | Endpoint(s) | Boards |
|------|-------------|--------|
| SportyBet | `factsCenter/event` + `alive-ng` WS | 41 |
| MSport | `facts-center/query/frontend/match/detail` | 28 |
| Betano | `/api/match-odds/{slug}/{id}/` (betRadarId = sr id) | 27 |
| 1xBet / 22Bet / BetWinner / MelBet / PariPesa | `LineFeed/GetGameZip?id=<9digit>` (MelBet via `melbet.com`) | 29 |
| BetWay | `BetBook/Highlights/` (eventId = sr id) | 8 |
| Bet9ja | `GetSports` + `GetEventsInGroupV2` (EXTID = sr id, odds inline in `O`) | 8 |
| BetKing | `feeds/prematch/GetEvents/en/{date}/0/0/1` (ExtProvIDItem = sr id) | 10 |
| BetPawa | `sportsbook/v4/events/lists/by-queries` + `/events/{id}` (`X-Pawa-Brand` header, widgets.id = sr id) | 30 |
| NairaBet / AccessBet | **Altenar** `api/widget/GetUpcoming` + `GetLivenow` | 5 |
| ForteBet | `api/web/v1/offer/full_offer` (POST, `MA<sr_id>`) | 2 (1X2+DC) |

## Endpoints discovered (browser CDP capture) — implement next

| Book | Platform / endpoint |
|------|---------------------|
| BC.Game | **Sportradar SPT** `sptpub.com/api/v5/prematch/brand/{id}/en/{ts}` + `/api/v5/live/...` |
| SureBet247 | `socket.surebet247.com/socket.io` (EIO=3) |
| Betgr8 | `wss://ng.v3.push.betgr8.com/socket.io` (EIO=4) |
| Mojabet | `mojabet.ng/apg/v0/sport/feed/...` + `wss://mojabet.ng/fpapi/ws/collect` |
| BetKing | `sportsapicdn-desktop.betking.com/api/feeds/prematch/matches/custommenu/en/{sportId}` (+ event-detail TBD) |
| BetPawa | `api/sportsbook/v4/categories/list/{id}` — needs `X-Pawa-Brand: betpawa-nigeria` + `X-Pawa-Language: en` headers; events endpoint TBD |
| Mozzart prematch | `getTspMatches` + `getBettingOdds` (POST; body TBD) |
| LivescoreBet | `gateway/v3/view/az/sports` (502 from curl, works in browser — needs cookies) |
| Bet365 | `premws-pt2.365lpodds.com/zap` (prematch WS) + `pshudws.365lpodds.com/zap` (live WS) |
| Ginjabet | AWS AppSync/MQTT `wss-eu-uk1.ws-amazon.com/mqtt` |
| Bet9ja | Palimpsest `GetEventsInDailyBundleV3` (EXTID = sr id; full-list endpoint TBD) |
| Streetbet/Ilobet | site ERR_CONNECTION_RESET (down/geo) |
| Betfair | exchange (not fixed odds) — different model |
| Blaze | login-gated (401) |
| Winline | `wss://wss.winline.ru/data_ng` binary — odds decoder TBD |

## Calendar (SportyBet)
- `match_calendar.active_football(hours=24)` → live + upcoming, de-duped by team names.
- Live matches can carry 15-digit Sportradar *live* ids (e.g. `111111114816020`) — distinct from prematch 8-digit ids.

## TODO (continuation)
1. Altenar feed (NairaBet + AccessBet) — GetUpcoming + event odds.
2. ForteBet `full_offer` POST body + parse.
3. BC.Game sptpub v5 prematch/live feed.
4. Bet9ja full prematch list (not just daily bundle) + BetKing event detail.
5. Expand Line family market mapping (G=19/20 team totals, BTTS, odd/even) for full depth.
6. SureBet247 / Betgr8 / Mojabet socket feeds.
7. Mozzart prematch `getBettingOdds` body; LivescoreBet via cookie'd session.
