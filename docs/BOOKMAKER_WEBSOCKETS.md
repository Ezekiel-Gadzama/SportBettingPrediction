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

## BC.Game — Socket.IO (EIO3, msgpack/binary)
- URL: `wss://socketv4.bc.game/socket.io/...`
- Binary frames (msgpack); room subscription base64-encoded (e.g. `user`, `game-support`)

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

## Line family (1xBet/22Bet/MelBet/BetWinner/PariPesa) — WS Cloudflare-blocked ❌
- URL: `wss://siteapi.cvio-digi.com/websocketcreate?brandId=<brand>`
- First cmd: `{"Command":"Settings","Data":{"LangCode":"en"}}`
- Blocked: `Refused WebSocket upgrade: 403` even with curl_cffi `impersonate="chrome"`.
  Only a real browser passes the Cloudflare "Just a moment…" challenge → not usable
  browser-free. HTTP `GetGameZip` remains the transport.

## Betano / BetPawa
- REST polling only; no odds WebSocket observed.

## BetKing (alt) — `st-push-prod.kingmakers.tech` (SignalR)
- Config reference only; not used (alive-ng Socket.IO is the wired path).
