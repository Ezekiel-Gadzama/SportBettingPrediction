# Bookmaker WebSocket protocols (captured via Chrome CDP)

## BetWay — SignalR (synapse-hub) ✅ wired
- Hub: `wss://feeds-roa2.betwayafrica.com/br/_apis/public-hub/synapse-hub`
- Handshake: send `{"protocol":"json","version":1}\x1e` → recv `{}\x1e`
- Subscribe: `{"type":1,"invocationId":"0","target":"SubscribeToEventUpdates","arguments":[{"eventIds":[<sr_id>]}]}\x1e`
  (fallbacks: `SubscribeToBetBookEventUpdates`, `SubscribeToEvent`)
- Odds push: `{"type":1,"target":"DisplayPriceUpdateAsync","arguments":[{"outcomeId":"...","priceDecimal":1.83,...}]}`
- Ping: recv `{"type":6}` → send `{"type":6}`
- Each message terminated by `\x1e` (0x1e).

## ForteBet — Socket.IO (EIO4, `/liveodds`) ✅ wired
- URL: `wss://www.fortebet.ng/socket.io/?EIO=4&transport=websocket`
- Connect namespace `/liveodds`, join room `["join",{"room":"OFFER"}]`
- Odds push: `["message","ZB64 <base64 zlib JSON>"]` → delta `{live:{update:{odds:{oddId:{odds}},event:{...}}}}`
- Uses `curl_cffi.requests.WebSocket` with `impersonate="chrome"` + `send_str` (text) to pass Cloudflare.

## Betgr8 — Socket.IO (EIO4)
- URL: `wss://ng.v3.push.betgr8.com/socket.io/?EIO=4&transport=websocket`
- Subscribe: `42["SPORT","30:en"]` → recv sports list; further "MATCH"/"EVENT" channels TBD

## SureBet247 — Socket.IO (EIO3)
- URL: `wss://socket.surebet247.com/socket.io/?EIO=3&transport=websocket`
- Default namespace (casino jackpots observed); sports odds channel TBD (navigate sports page)

## BC.Game — Socket.IO (EIO3, msgpack/binary) + SPT HTTP poll
- Casino URL: `wss://socketv4.bc.game/socket.io/...`
- Binary frames (msgpack); room subscription base64-encoded (e.g. `user`, `game-support`)
- Sports odds: Betby SPT HTTP ` /api/v5/live/brand/{brand}/en/{version}` (versioned poll). Headed Chrome on `/sports/live/soccer` opened only the casino socket.
- SPT also exposes `wss://api-k-c7818b61-623.sptpub.com/api/v1/ws_new?brand_id=…&lang=en`. Browser-free connect succeeds; handshake requires a settings `token` that anonymous `/settings` does not return. Socket actions in the SPT bundle are bets/cashout/promo/widgets, not live odds. Feed stays HTTP (`has_websocket_odds=False`).

## Mojabet
- `wss://mojabet.ng/fpapi/ws/collect` is FINGERPRINT tracking only; odds are HTTP (`apg/v0/sport/feed/...`)

## SportyBet (reference, already wired)
- `wss://alive-ng.sportybet.com/socket.io/?EIO=3` — GROUP topic `<sport>^...^<eventId>^<m>^~^~^odds`, base64 JSON array
  (see `Database/Get_data/sportybet_api/odds_socket.py`)

## MSport
- `wss://wsxx.msport.com` / `wsng.msport.com` — UOF `^odds` topic (scaffold in `msport_odds_socket.py`)

## Bet9ja / BetKing — UOF Socket.IO (alive-ng) ✅ wired
- Bet9ja:  `wss://alive-ng.bet9ja.com/socket.io/?EIO=3&transport=websocket`
- BetKing: `wss://alive-ng.betking.com/socket.io/?EIO=3&transport=websocket`
- Same protocol + topic as SportyBet (GROUP `<sport>^...^<eventId>^<m>^~^~^odds`, base64 body).
- Reuse `SportyBetSocket` parameterized with `socket_url`/`origin`/`referer` (see `odds_socket.py`).
- Wiring: `Bet9jaOddsFeed`/`BetKingOddsFeed.stream_market_boards` → `UOFOddsFeed`.

## AccessBet / NairaBet (Altenar) — raw JSON WebSocket ✅ wired + verified browser-free
- URL: `wss://accessbet.com/ws/` (NairaBet analogous `wss://www.nairabet.com/ws/`)
- Subscribe: `{"subscribe":{"internalId":"<ts>-<rand>","object":"primaryfixtures"}}`
- Match subscribe: `{"subscribe":{"object":"match","ids":"<altenar_id,...>"}}`
- Live markets: `{"subscribe":{"object":"all","markets":"1004,1013,...","matchfilter":"live"}}`
- Push: `{"messages":[{"object":"market","matchId":...,"marketTypeId":3389,"special":"2.5",
  "selections":[{"outcome":"1","odds":1.8},{"outcome":"2","odds":...}]}]}`
- Uses `curl_cffi.requests.WebSocket` (impersonate=chrome) — plain `websocket-client` is 403.
- `marketTypeId` is a separate id space from the HTTP `typeId`; market type is inferred
  from the outcome names (`Over/Under`→totals, `1/X/2`→1X2, `1/2`+line→handicap, `Yes/No`→BTTS).

## Line family (1xBet/22Bet/MelBet/BetWinner/PariPesa) — HTTP live poll, no odds WS
- Headed Chrome CDP (`Network.enable` before navigate/reload) on live list **and** in-play match pages for `1xbet.ng`, `22bet.ng`, `betwinner.ng`, `paripesa.ng`, `melbet.com`. No human-verification wall.
- In-play proof, Aston Villa vs Liverpool `783696306`, 1st half, clock running (not HT): 1xBet `11:32`→`11:41`; 22Bet `passed 11:49`→`12:01`; BetWinner `12:19`→`12:26`; PariPesa `12:39`→`12:47`; MelBet.com `13:00`→`13:09`. `gameEvents` `scores.timer.timeRun=true`, `timeSec` 424→535 on 1xBet.
- Odds are not painted as DOM text. MelBet/1xBet/BetWinner/PariPesa draw markets on HTML5 canvas (`canvas.market-grid-canvas__canvas`). Pinia store `game` holds `currentGameId=783696306`, `marketGroups`, `unparsedEventGroups`, and `cf`/`cfView`. Canvas is the renderer; HTTP fills the store.
- Live odds arrive by polling `GET /service-api/main-live-feed/v3/gameEvents` (and `gameInfo`). Observed match poll gaps: MelBet **~5.8 s**, 1xBet **~5.9 s**, 22Bet **~5.0–6.1 s**, BetWinner **~5.9–6.4 s**, PariPesa **~6.6 s**. Earlier match capture: 1xBet `gameEvents` ×9 / 55s, no WS/SSE; 22Bet ×10 plus video `wss://new.maxizone.win/playerzone` (MessagePack player, not odds); BetWinner ×10, no WS; PariPesa ×9, no WS; MelBet.com ×7, no WS.
- MelBet betting entry `https://v3.traincdn.com/sys-static/sys-betting-app-static/Desktop/Melbet/entry-6aed95c3d7.js`: live `BettingTimerName.GAME_COMPONENT` interval `Ti=1e3*5` (**5000 ms**). `useIntervalUpdate` → `createInterval` → recursive `setTimeout` → `loadLiveGameEvents` → HTTP `Qm` `/service-api/main-live-feed/v3/gameEvents`. Host entry, shared base-app, and **227** loaded MelBet betting chunks: **0** `WebSocket` / `EventSource` / `wss://` / sportfeed / SignalR / RSocket / CometD / socket.io. Same zero-socket result on 1xBet, BetWinner, PariPesa, MelBet.com entry bundles and 22Bet `betting.7d0c92ed5531284c.bundle.js`.
- MelBet live watch on `783696306`: 1X2 `cf` moved `1.78/4.02/4.10` → `1.75/4.10/4.18` → `1.33/5.90/7.60` with only repeated `gameEvents` fetches; Pinia later showed `1.24/6.95/9.60`. After `Network.enable`+reload: 0 WS created, 0 EventSource, 0 WS frames.
- Iframes/workers (`mc.yandex.ru`, `widget.suphelper.top`, `domain-sw.js`, MelBet `pwa-sw.js`) carried no odds socket. 22Bet Maxizone frames were SignalR handshake + `ConnectClient`, not odds.
- Alternate `wss://ws.sportfeed-def.com/v3/{rid}/2/2/0/783696306` connects browser-free, returns an 8-byte hello, then repeating **23-byte** keepalive frames. No odds diffs. The live MelBet page never opens this socket. Sportfeed is keepalive-only.
- `wss://siteapi.cvio-digi.com/websocketcreate` remains Cloudflare 403 browser-free for brandIds 159/151/152/188/412.
- `has_websocket_odds` stays False. HTTP snapshot + poll remains the transport. No `stream_market_boards`. Do not wrap `gameEvents` polling as push.

## Betano — SignalR contenthub ✅ wired
- Hub: `wss://www.betano.ng/contenthub?platformType=1`
- Handshake: `{"protocol":"json","version":1}\x1e`
- Join: `joinLiveOverviewGroupWithOptions` + `joinLiveEventGroup`
- Push: `NewLiveEventDiff` / `NewLiveOverviewDiffs`, argument is base64 LZ4 JSON diffs
- Live snapshot: `/danae-webapi/api/live/overview/latest?includeVirtuals=true&queryLanguageId=1&queryOperatorId=15`
- Browser-free `curl_cffi` `impersonate=chrome136`. `has_websocket_odds=True`.
- Stream test Maccabi Tel Aviv vs Hapoel Beer Sheva: snapshot 1x2 `1.24/4.65/15.5` → push `1.23/4.75/17.0`.

## BetPawa — RSocket ✅ wired
- URL: `wss://websockets.betpawa.com/rsocket`
- SETUP + REQUEST_CHANNEL `event.sportsbook.public.v2` with
  `sportsbook_odds_proto_id_<eventId>` (`compression:false` so the payload is JSON).
- Odds value is a latin-1 protobuf `SocketEventOddsProto` (price id + double odds).
- Browser-free replay confirmed on in-play football. `has_websocket_odds=True`.
- HTTP `/api/sportsbook/v4/events/{id}` remains the snapshot fallback.
- Stream test Crystal Palace vs AFC Bournemouth (`39846873`): 1x2 `3.37/3.17/2.28` → `3.5/3.0/2.3`.

## LivescoreBet — CometD gateway currently 502
- Browser opens `wss://gateway-ng.livescorebet.com/cometd`.
- Gateway HTTP and WS currently return 502 from both browser-free clients and the
  headed page (`We're experiencing some problems`). No in-play event could be opened.
- `has_websocket_odds` stays False until the gateway is reachable.

## BC.Game — SPT HTTP version poll, no sports odds WS
- Live list polls `https://api-k-c7818b61-623.sptpub.com/api/v5/live/brand/.../en/{version}`.
- Page sockets: Intercom + `wss://socketv4.bc.game/socket.io` ping/pong only.
- SPT `wss://api-k-c7818b61-623.sptpub.com/api/v1/ws_new?brand_id=…&lang=en` connects browser-free; handshake needs a settings token anonymous `/settings` does not return. Bundle actions are bets/cashout/promo/widgets, not odds.
- `has_websocket_odds` stays False.

## BetKing (alt) — `st-push-prod.kingmakers.tech` (SignalR)
- Config reference only; not used (alive-ng Socket.IO is the wired path).
