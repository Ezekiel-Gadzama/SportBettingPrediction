# Task: (A) get REAL WebSocket push (browser-free) for the 1xBet-family (Line) live odds,
#       (B) wire the remaining hard books that are still AttemptOddsFeed

You are continuing work on a browser-free cross-book arbitrage bot on Windows.

This prompt has two parts:
- PART A (main text below): replace the Line family's HTTP polling with a real WS push.
- PART B (see the two sections near the end — "STILL UNWIRED" and "VPN / GEO notes"):
  wire the remaining bookmakers still on `AttemptOddsFeed` (SureBet247, Bet365, Winline, Mojabet,
  Blaze, Streetbet, Betfair, Ginjabet, LivescoreBet, N1Bet, MozzartBet). Sites that cannot be
  accessed through the Nigerian VPN can be excluded (list at the end).

## Environment

- Repo: `C:\Users\Ezekiel\PycharmProjects\SportBettingPrediction`
- Python: `venv\Scripts\python.exe` (Python 3.13)
- Installed: `curl_cffi 0.17.1`, `websocket-client`, `duckdb`, `selenium`, `msgpack`
- A Chrome instance is running with a cloned profile and remote debugging on `http://127.0.0.1:9222`
  (profile dir `.chrome_clone` — Chrome actually uses `.chrome_clone\Default`). It has already passed
  Cloudflare on melbet.ng / 1xbet.ng / betano.ng and has live match pages open for all Line brands.
  You can inspect it with CDP (`/json/list`, `/json/version`) and use `Runtime.evaluate` with
  `awaitPromise` to run fetch inside a page (that passes Cloudflare because it is the browser).

## The bookmakers (Line family)

1xBet (1xbet.ng), 22Bet (22bet.ng), BetWinner (betwinner.ng), PariPesa (paripesa.ng),
MelBet (melbet.com — note: use melbet.com, NOT melbet.ng; melbet.ng is Cloudflare-gated and is a
different front-end). They share the same "Line" platform and the same game ids.

## What is already done (verified this session)

All in `sportbetting/feeds/line_feed.py` (454 lines):

- `class LineOddsFeed(OddsFeed)` with `__init__(bookmaker, site_origin)`,
  `capabilities()`, `match_url(event)`, `_get_game_zip(gid)`, `fetch_market_boards(event)`,
  `_get_live_game_events(gid)`, `_boards_from_live_groups(...)`, `_boards_from_value(...)`.
- `line_feed_for(book_id)` maps:
  `ONEXBET=https://1xbet.ng`, `MELBET=https://melbet.com`, `TWOBET=https://22bet.ng`,
  `BETWINNER=https://betwinner.ng`, `PARIPESA=https://paripesa.ng`.

### Prematch (working)

`GET <origin>/service-api/LineFeed/GetGameZip?id={gid}&lng=en&isSubGames=true&GroupEvents=true`
→ `Value.E[]` with `G` (group id), `T` (outcome type), `C` (odds), `P` (line parameter).

`_LINE_MARKETS` mapping (group id → market type → type→outcome key):
- 1 → 1x2 {1:home, 2:draw, 3:away}
- 8 → double_chance {4:1x, 5:12, 6:x2}
- 17 → total_goals {9:over, 10:under} → spec `total` from P
- 2 → asian_handicap {7:home, 8:away} → spec `hcp` from P
- 27 → european_handicap {424:home, 425:draw, 426:away} → spec `hcp`
- 15 → home_total_goals {11:over, 12:under} → spec `total`
- 62 → away_total_goals {13:over, 14:under} → spec `total`

### Game-id resolution (working)

- `resolve_game_id(home, away)` → scrapes `<origin>/en/line/football` HTML for links of form
  `/en/line/football/{tournamentId}-{slug}/{gid}-{slug}`; helper `_link_entries(html)` (also handles
  JSON-escaped `\/` links used by 22bet); `_slug_match(slug, home, away)` fuzzy-matches team names.
  Caches gid in `_GAME_ID_CACHE`, path in `_GAME_ID_PATH`, negative cache 5 min.
- `resolve_live_link(home, away)` → scrapes `<origin>/en/live/football/` for the SAME link shape but
  with `live`; returns `(gid, path)`; caches in `_LIVE_LINK_CACHE`.
- `match_url(event)` returns the exact live/prematch URL (path can come from any mirror because game
  ids are shared; paths start with `/en/...` and work on all origins).

### LIVE (NEW — working, via HTTP polling)

`GET <origin>/service-api/main-live-feed/v3/gameEvents?<query>`

Per-origin query strings — **parameter ORDER MATTERS** (reordering ⇒ 400
`{"type":"feed/InvalidQueryParametersException"}`):

- 1xbet.ng:    `cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=412&grMode=4&lng=en&marketType=1&ref=159`
- betwinner.ng:`cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=526&grMode=4&lng=en&marketType=1&ref=152`
- 22bet.ng:    `cfView=3&countEvents=250&country=132&fcountry=132&gameId={gid}&gr=243&grMode=4&lng=en_GB&ref=151`
- paripesa.ng: `cfView=3&countEvents=250&fcountry=132&gameId={gid}&gr=758&grMode=4&lng=en&marketType=1&ref=188`
- melbet.com:  same as 1xbet (gr=412, ref=159)

Response structure:
- top-level `eventGroups` = **full-time** markets
- `subGamesForMainGame[]` = halves/corners subgames (currently ignored)
- each group: `{groupId, shortGroupId, events: [[{type, cf, parameter?, blocked?}, ...], ...]}`
  - odds = float `cf`; `blocked: true` outcomes are skipped (suspended)
  - group 2 (asian handicap): the away `parameter` is the negation of the home one → pair home p
    with away −p (missing parameter ⇒ 0). `_boards_from_live_groups` does this.
  - totals groups: group by `parameter` (same value for over and under)

Result: **26 live boards per book** — 1x2 (1), double_chance (1), total_goals (6 lines),
asian_handicap (5), home_total_goals (4), away_total_goals (4), european_handicap (5).

Verification: `venv\Scripts\python.exe scripts\test_line_live.py` prints 26 boards for each of the
5 brands (test fixture: live match "Al-Seeb Sports Club" vs "Al-Shabab Barka").

### How the feed is currently consumed

- `sportbetting/streaming.py` → `RealTimeArbEngine`: for feeds with `capabilities().has_websocket_odds`
  it runs `feed.stream_market_boards(event, max_seconds=...)`; for others it calls
  `feed.fetch_market_boards(event)` every `http_poll_seconds` (default **8.0s**; was 30s).
- `LineOddsFeed.capabilities()` has `has_websocket_odds=False` (because WS is Cloudflare-gated).

## The remaining task — the REAL push channel

Find a browser-free way to receive live odds for the Line family over **WebSocket push** (or prove
impossible and document the best alternative).

### Observed WebSocket endpoints (captured from the Chrome tabs via CDP)

From the MelBet tab (melbet.ng front, which may differ from melbet.com):
- `wss://siteapi.cvio-digi.com/websocketcreate?brandId=1003`
  - first client command: `{"Command":"Settings","Data":{"LangCode":"en"}}`
  - frames are binary (CDP base64), e.g. `AAFpl84CmV3bzwA/5pINCTZPwsMBwsM=`, `zSEBBMA=`
- `wss://ws.sportfeed-def.com/v3/50cf6697-9dfb-4591-bb33-b36fc4245385/2/2/0/469458243`
  - systemRID `50cf6697-9dfb-4591-bb33-b36fc4245385`; binary frames
- other sockets: releasemanagementapi.sportdigi.com (maintenance), widget.me-talk.ru (chat)

For the 1xbet.ng / 22bet.ng / betwinner.ng / paripesa.ng tabs after reload **no WebSocket was seen**
(22bet only `wss://maxizone.win/playerzone?id=...` = chat widget). They poll
`/service-api/main-live-feed/v3/gameEvents` every ~2–5s — captured many calls in the CDP capture.

### Cloudflare blocking evidence

- `curl_cffi.requests.WebSocket().connect('wss://siteapi.cvio-digi.com/websocketcreate?brandId=1003',
  impersonate='chrome')` → `Refused WebSocket upgrade: 403`.
- curl_cffi HTTP to **melbet.ng** `/service-api/...` → 403 HTML `<title>Just a moment...</title>`
  (Cloudflare challenge).
- We dumped all Chrome cookies via CDP to `logs/chrome_cookies.json` (286 cookies incl. `cf_clearance`
  for melbet.ng, 1xbet.ng, betano.ng) and the real UA (`Chrome/159.0.0.0`); tried curl_cffi Session
  with those cookies + UA → still 403. Cookie replay does not bypass CF.
- **melbet.com is NOT CF-gated**: service-api + live pages work via curl_cffi 200 (this is the
  origin the feed uses for MELBET).

### Alternate feed available browser-free (msgpack)

`api.sportfeed-def.com/v3/InitialFeedService/GetTree/{systemRID}/2/2/NG` → 200, `application/octet-stream`,
`content-encoding: br`, MessagePack. Decoded with `msgpack.Unpacker(raw=False, strict_map_key=False)`:
sequence of objects `0`, `1`, `1000`, then a 39-item list (sports) of the shape e.g.
`[1, 1001, 'Football', 'Football', False, [countries → tournaments → games ...]]`, games like
`[43405541, 17986398696923582, 10000, 47027, Timestamp(...), False, False, False, False, False, 0, None]`.
`.../GetBufferedCacheChangesGeneral/{systemRID}/2/2/NG/0` returned 400 on a guess.
This may be an alternative (non-CF) source for MelBet's feed — worth exploring.
`ws.sportfeed-def.com` was NOT tested with curl_cffi WebSocket yet — try it: it may be open.

### Suggested angles

1. Try connecting to cvio-digi from curl_cffi `WebSocket` / websocket-client with full browser-like
   headers (Origin, UA Chrome 159, Sec-Fetch-*, etc.). Find the correct `brandId` for each brand
   (melbet 1003 known; capture `Network.webSocketCreated` on the other live tabs via CDP to see theirs).
2. Test whether cvio-digi is really behind Cloudflare bot management or just needs proper upgrade
   headers/cookies. Try curl_cffi `impersonate` variants (chrome/chrome136/safari) and `extra_fp`.
3. Try `wss://ws.sportfeed-def.com/v3/{systemRID}/2/2/0/{eventId}` via curl_cffi WebSocket (not
   CF-protected maybe). Need to decode the binary protocol: get protocol from capture frames.
4. Decode the sportfeed-def msgpack HTTP protocol (GetTree etc.) and look for a changes/push endpoint.
5. Note that the site itself polls `gameEvents` every 2-5s. If no push exists for these brands,
   document that and improve polling (e.g. poll same cadence, conditional requests/deltas) instead.

### Hard constraints

- NEVER compare live odds against prematch (`EventRef.is_live` must be respected).
- Do not break existing prematch (GetGameZip) or the new live (service-api) coverage.
- No Selenium/Chrome in the bot runtime path (browser is discovery-only). A browser-free HTTP poll
  is the acceptable fallback.
- Must be verified against real endpoints: print board counts per brand.
- If a WS is found: set `capabilities().has_websocket_odds=True` and implement
  `stream_market_boards(event, max_seconds)` (see pattern in `sportbetting/feeds/uof_feed.py`,
  `altenar_feed.py`, `fortebet_feed.py`).
- Be gentle with request rate: the site itself polls ~2–5s.

## Evidence / files

- `logs/hard_books_push_capture.json` — WS URLs, API list, frames for the 7 opened sites (melbet,
  1xbet, 22bet, betwinner, paripesa, betano, betpawa)
- `logs/hard_books_push_capture2.json` — betgr8, surebet247, bcgame
- `logs/chrome_cookies.json` — cookies + UA from Chrome
- `scripts/cdp_ws_capture.py`, `cdp_ws_capture2.py`, `cdp_service_api_probe.py`,
  `cdp_inpage_fetch.py`, `cdp_get_cookies.py`, `cdp_dump_cookies.py`, `cdp_live_feed_probe.py`,
  `cdp_open_tabs.py` — CDP helpers (port 9222)
- `scripts/test_line_live.py` — verifies the 5 brands' live service-api (26 boards each)
- `scripts/probe_line_live_*.py`, `probe_melbet_com_live.py`, `probe_sportfeed_tree*.py` — discovery probes
- `sportbetting/feeds/base.py` — `OddsFeed` (capabilities, fetch_market_boards,
  stream_market_boards, match_url, offered_event_ids)
- `sportbetting/streaming.py` — `RealTimeArbEngine`
- `Database/Get_data/sportybet_api/odds_socket.py` — `SportyBetSocket` (Socket.IO helper)
- `docs/BOOKMAKER_WEBSOCKETS.md`

## Appendix — other hard books status (as of this commit)

### Already wired & verified — do NOT redo

- **BC.Game** → `sportbetting/feeds/bcgame_feed.py` (new). Betby/Sportradar SPT API, browser-free.
  `curl_cffi` must use `impersonate="chrome"` only (safari/chrome136 get 503 "access blocked").
  - search: `https://api-k-c7818b61-623.sptpub.com/api/v1/search/query?q={team}&lang=en`
    → `found[]` entries `type=="match"`, `id`, `strings` (only the matched team), `scheduled` (unix s),
    `parent_sport_id=="1"` for football.
  - detail: `/api/v4/live|prematch/brand/2103509236163162112/event/en/{eventId}`
    → `events[eventId].markets = {marketId: {specifier: {outcomeId: {"k": odds}}}}`.
  - market map: 1=1x2(1/2/3), 10=double_chance(9=1X,10=12,11=X2), 18=total_goals(12=over,13=under, spec `total=1.5`),
    16=handicap(1714=home,1715=away, `hcp=-1.5`), 11=draw_no_bet(4/5), 29=btts(74=yes,76=no),
    19=home_total, 20=away_total(12/13).
  - verified: **live 22 boards, prematch 36 boards**; match_url built from sport/category/tournament slugs.
- **BetGr8** → `sportbetting/feeds/betgr8_feed.py` (new). REST + Socket.IO push, browser-free.
  - api base `https://ng.api.betgr8.com`; live list `/api/sb/pal/live/sport/en/1/1`,
    prematch tree `/api/sb/pal/sports/en/3`, detail `/api/sb/pal/live/event/en/{id}` or
    `/api/sb/pal/event/en/{id}`; `E.p.id == "sr:match:<sr_match_id>"` (direct calendar match).
  - detail `MKT` = market defs, `O` = `{"1_<marketId>": {"<marketId>_<outcomeId>[@line]": {"v": odds}}}`.
    Template ids: 1=1X2, 10=DC (9=1X,10=12,11=X2), 11=DNB (4/5), 27=BTTS (74/76),
    17=Total (12=over,13=under, `@line`), 18=Home Total, 19=Away Total, 14=European Handicap (1711/1712/1713).
  - WS `wss://ng.v3.push.betgr8.com/socket.io/?EIO=4&transport=websocket` via curl_cffi WebSocket:
    send `40` → `42["SPORT","30:en"]` → `42["GROUPMKT","1:30:en:1"]`;
    `42["GROUPMKT", {isSnap, E:[events], O:{eventId:{"1_1","1_2","1_3"}}}]` → live 1X2 push (all ~60 live
    football events). Other markets only via REST detail.
  - verified: prematch 21 boards, live 15 boards, WS stream yields 1x2 (~1.7 s).
- **Line family live** → `sportbetting/feeds/line_feed.py` (already described above; 26 boards × 5 brands).
- **BetPawa** → `betpawa_feed.py` HTTP polling works; WS `wss://websockets.betpawa.com/rsocket`
  (RSocket over WebSocket, binary) discovered on the live list page — NOT decoded (could be a future push).
- **Betano** → `betano_feed.py` HTTP (`/api/match-odds/{slug}/{betanoId}/`); no WS captured.
- Everything else listed in the registry as wired (sportybet, bet9ja, msport, betking, betway,
  fortebet, nairabet, accessbet, mozzartbet, 1xbet/22bet/melbet/betwinner/paripesa) is implemented.

### Calendar-level verification (round 32)

`active_football(hours=24, include_live=True)` → 75 events (15 live).
- **BC.Game**: resolved only **5/15** in 60.6s (search-based, slow). The correct candidate WAS found
  for the others (e.g. Pwd Bamenda → 2749668843512180759) but the live detail returned
  `events: {}` → `_verify` fails (BC.Game does not carry a live detail for that event).
  After the burst of ~40 search/detail requests the SPT API startet returning
  **503 "access blocked"** → needs throttling/backoff (and `impersonate="chrome"` only).
- **BetGr8**: resolved **14/15** in 2.4s (index-based, fast); `fetch_market_boards` for the first
  live calendar event returned **7 boards in 2.5s** (fewer than the 15 earlier — some markets
  suspended/changed at that moment).
- A short `stream --books bcgame,betgr8` run discovered 74 matches but produced no new ARBs
  (per-feed errors are only logged at DEBUG level: `log.debug(...)` in streaming.py).
- **Round 33 fix (BC.Game)**: added request throttling (`_SPT_MIN_INTERVAL = 0.35s` between SPT
  calls), a 45s search cache, early stop after the first query that yields candidates, and skipping
  the extra detail-verify when there is exactly one candidate → **BC.Game now resolves 14/15 in
  24.9s** (was 5/15 in 60.6s), board fetch works (5 boards for one late live event; many markets
  suspended). BetGr8 14/15 in 3.7s (0 boards at that same late moment — suspended).

### STILL UNWIRED — still `AttemptOddsFeed` in `sportbetting/feeds/registry.py`

Goal: discover their real HTTP/WS endpoints (browser network capture via CDP is fine for discovery),
write an `OddsFeed` (see `sportbetting/feeds/base.py`), register it in `registry.py`, verify with real odds.

1. **SureBet247** — sports odds inside iframe
   `https://sport-iframe.serhjs.xyz/sports/football/events/{slug}-sc-{id}?language=en&currency=ngn&seq=last`
   (Qwik SSR app, ~530 KB, compressed Qwik state — apiHost/apiKey/WSConnectionUrl are obfuscated
   references). WS `wss://sport-iframe.serhjs.xyz/crtc` (protocol unknown — maybe Centrifugo;
   grepping the Qwik build chunks for "crtc" found nothing). Main-site WS
   `socket.surebet247.com` is casino-only (`user_win`, `jackpot`). Performance entries show only
   static assets (no XHR). `curl_cffi` GET of the iframe HTML returns 200 (SSR).
   Also tried Qwik q-data endpoints (round 37): `.../{event}/q-data.json` → 200 6.9KB but `odds:0`
   (page config only); `?q-data.json` → the same 416KB SSR HTML (no team names in it);
   `...sc-20546918&q-data.json` → 1.68MB landing HTML (no team names). No odds found in the HTML,
   and the SSR Qwik state doesn't carry the event data either.
2. **Bet365** — heavily obfuscated (zap); nothing captured.
3. **Winline** — `Bookmaker.odds_ws_url = wss://wss.winline.ru/data_ng?client=newsite&nb=true`
   (binary WS; decimal-odds parser not implemented). Verified reachable: `curl_cffi` GET
   `https://winline.ru/` → 200 (Russian site, no geo-block text). CDP capture of the home page:
   only WS is `wss://wss.winline.ru/data_ng?client=newsite&nb=true` (odds presumably binary there);
   HTTP APIs seen are static-data only (`/api/static-data/settings/desktop`, `/api/v2/getip`,
   `/api/cls/packs/web-full.json`, `/api/static-data/promo/...`, `/assets/json/market-priorities.json`).
   `curl_cffi.requests.WebSocket().connect(...)` with Origin/Referer/UA Chrome 159 → **CurlError 35
   BoringSSL SSL_ERROR_SYSCALL connection closed** (browser connects fine) → fingerprint-gated.
   Next: decode the browser WS frames (CDP) + mimic headers/fingerprint.
   - Frames are text: client sends commands `lang`, `AA==`, `data`, `WINLINE`, `getdate`;
     server replies base64 → gzip → a **binary protocol** (length-prefixed strings such as
     "FullTime"/"RegularTime"/"Итог" + Russian sport names). Not JSON — needs a custom
     binary decoder (the client JS decoder is in winline.ru/assets/js/main.<hash>.js).
     (scripts/cdp_winline_frames_decode.py decodes base64+gzip.)
4. **Mojabet** — APG API needs auth headers (browser sends them; captured via CDP
   `Network.requestWillBeSent` → `request.headers`):
   `X-Api-Key: c6089fae-368f-404e-a54b-e1634f4b8519`,
   `X-Application-Id: fef7252f-e97f-4375-85f8-cf649572b99e`, `X-Host: mojabet.ng`,
   `X-Timezone: Europe/Moscow`, `X-Language: en`, `X-Channel: MOBILE_WEB`,
   `X-Platform: web-mobile`, `Content-Type: application/json`, `Origin: https://mojabet.ng`.
   Without them every `/apg/...` call → 400 `{"error":{"code":"BadRequest","message":"Missing API key"}}`.
   With them:
   - `GET /apg/v0/navigation/sport/widgets/event-content?eventId=20503890` → 200 `{payload:{event:{…}}}` but `content: null`.
   - `GET /apg/v0/navigation/sport/widgets/event-scoreboard?widgetId=…&eventId=…` → 200, event scoreboard only.
   - `GET /apg/v0/widgets/v1/widgets/{uuid}` → widget configs (e.g. Sportsbook Menu).
   - `GET /apg/v0/navigation/sport/widgets/top-parlays?widgetId=0e0a1bae-47d0-4e7e-a3ef-a645112f27d1&itemId=474bb9c5-5448-4a6c-85e2-e8ab77d26f3c&context=event&entityIds=20503890`
     → 200, `payload` = 4 parity/top-market groups mixing several events, `{key:{eventId,marketType,period,values,outcomeType}, odd:110, marketName:"Full-time result", outcomeName:"Al-Jazira Club", event:{…}}`
     (odd = odds*100; e.g. 110 → 1.10). NOT the full event markets — small top-parlay subset only.
   - `q-data.json` (Qwik SSR data, 200 browser-free) has page config only, no odds.
   - q-data widget UUIDs include `0e0a1bae…` = "Event Markets(Fastbook only)" (ContextEventMarkets),
     `5806c59d…` = "Event's Content" (EventContent), `aee7fa10…` = "Related Events".
   - WS `wss://mojabet.ng/fpapi/ws/collect` is a fingerprint collector — NOT odds.
   - event page URL: `/en/sports/football/events/{slug}-{id}`; live: `/en/sports/football/live`.
   - The live list widget call `apg/v0/navigation/sport/widgets/sport-events` requires `context` and
     `entityId` query params (400 validation error otherwise) — capture the full URL for it.
   - The event page **does render live odds** (e.g. 1.10 / 8.00 / 26.00, "Total Over 1.5 …") after reload,
     but no XHR carried them: after `Page.reload` the only XHR/fetch were the localization calls +
     `top-parlays` + `metatags`. So the render source is still unknown.
   - SSR HTML contains `<script type="qwik/json">` (388 KB, 7547 `objs`). Qwik refs are base-36
     indices into `objs` (`int('1gk',36)=1892` → `"football"`, `2mw`→`"Al-Jazira Club"`). Decoded
     state has page config + odds-boost tables only (e.g. {"odd":1.02,"percent":"2%"}) — no running odds.
     `ctx` (503 entries) has no odds either. (helper: scripts/probe_mojabet_qwik_decode.py,
     probe_mojabet_qwik_resolve.py; state cached to logs/mojabet_qwik_state.json, logs are gitignored.)
   - Mojabet's page is controlled by a **Service Worker** `https://mojabet.ng/pm-sw-dextra.js`
     (`navigator.serviceWorker.controller.scriptURL`), but `Target.getTargets` does NOT list a
     mojabet service_worker target (dormant) → its network is not visible in page-level Network.
     Tried `Target.setAutoAttach` (flatten) + reload: the SW session did attach
     (`service_worker | https://mojabet.ng/pm-sw-dextra.js`) but recorded **no** requests;
     the page session's 179 requests were the same asset/localization/top-parlays calls as before.
     Also: the SSR HTML (curl) has NO odds values (no "1.10"/"8.00"/"26.00" anywhere).
     So the rendered odds source is still unknown.
   - OPEN: find the real full-markets endpoint for an event (event-content content is null;
     top-parlays is only a small subset; Qwik state doesn't hold the odds).
5. **Blaze** — HTTP 401 (login-gated sportsbook).
6. **Streetbet/Ilobet** — site connection fails (down / reset).
7. **Betfair** — 403 (exchange).
8. **Ginjabet** — page title "200 Country Blocked".
9. **LivescoreBet** — `LivescoreBetOddsFeed` exists (gateway-ng `sportsbook/gateway/v1`,
   integration="partial") — check/verify and complete it.
10. **N1Bet** — registry gives `MultiUOFOddsFeed` whose note says "Adapter stub"; `uof_paths.py` has
    `https://n1bet.ng/api/ng` entries. Tested: `n1bet.ng/api/ng/factsCenter/...` returns the SPA
    HTML (1.4MB), not JSON; the Chrome tab title is **"Restricted region"** → geo-blocked through the
    Nigerian VPN. **CAN BE EXCLUDED.**
11. **MozzartBet** — `MozzartOddsFeed` exists (partial; live-only liveroom GROUP snapshot).

Suggested order: try reachable ones first (surebet247, livescorebet, n1bet, mojabet, bet365, winline)
with headed Chrome + CDP capture; skip the ones unreachable over the Nigerian VPN (below).

## VPN / GEO notes (read before probing!)

The machine reaches the sites through a **Nigerian VPN** (this is how the Nigerian books are accessed).
Connectivity was flaky (DNS timeouts) — re-check with a `curl_cffi` GET before probing.

**REQUIRES the Nigerian VPN (keep it ON):** the Nigerian-facing books —
SportyBet, Bet9ja, BetKing, BetPawa, Betano, MSport, BetWay, AccessBet, NairaBet, ForteBet,
SureBet247, BetGr8, and the other `.ng` sites.

**CAN BE EXCLUDED — not accessible / blocked through the Nigerian VPN (do NOT spend time):**
- **Ginjabet** — "200 Country Blocked"
- **Blaze** — HTTP 401 (login-gated)
- **Streetbet / Ilobet** — connection failure (ERR_CONNECTION_RESET / down)
- **Betfair** — 403
- **N1Bet** — browser tab title "Restricted region" (geo-blocked; the factsCenter paths just return the SPA HTML)

**Verified reachable (HTTP 200) with the current (Nigerian VPN) setup — candidates to wire first:**
`bet365`, `winline`, `mojabet`, `livescorebet`, `surebet247` (betgr8/bcgame already wired).

Note: after VPN switches the exit IP changes; Cloudflare cookies (cf_clearance) may die — re-open the
Chrome tabs and re-pass the challenge if you see "Just a moment...".

