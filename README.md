# **AE:** *Single-Repo AEI*
Simulated trading engine with a TWA-like dashboard and a Telegram bot relay, in one repo. No worker, no Heroku, no Cloudflare relay, no webhook, no broker.

Everything in every response is simulated: no broker, no MT4 OrderSend, instant fill at last price. Every API response carries `simulated: true`.

## Files

| File | What it is |
| --- | --- |
| `main.py` | Engine, feed, bot relay (getUpdates polling), shared control handler |
| `dashboard.py` | Local TWA-like dashboard, binds 127.0.0.1 only |
| `run.sh` | The only runner. Loads `.env`, prompts for secrets, starts `main.py` in the foreground |
| `.env` | Local config, mode 600, gitignored. Created by `run.sh`. Never committed |
| `.gitignore` | Ignores `.env`, `.env.tmp`, `__pycache__/`, logs |

## Quick start

```bash
bash run.sh --check   # compile + config check. No prompts, no .env write, no engine
bash run.sh           # start in the foreground. Ctrl+C stops everything
```

On first run `run.sh` prompts for `TELEGRAM_CHAT_ID` once and saves it to `.env`. On every restart it prompts for `TELEGRAM_BOT_TOKEN` and keeps it in memory for that run only.

Dashboard: `http://127.0.0.1:8080` (or `https://<port>-<WEB_HOST>` in Cloud Shell Web Preview). `main.py` prints the link at startup.

Startup takes a while on purpose: the engine seeds the last 200 bars and replays every bar through the real tick path to determine state. That replay can take about 30s. It is not a hang. No orders, toasts, or pushes are emitted during replay. Do not Ctrl+C during it unless you mean to stop the engine. The same replay runs on `/reset`, `/symbol`, and `/start_feed`.

## Credentials: the one rule

| Secret | Saved? |
| --- | --- |
| `TELEGRAM_BOT_TOKEN` | Never. Prompted every restart, exported in memory for that run only, never written to `.env` or disk. `run.sh` strips any `TELEGRAM_BOT_TOKEN` line from `.env` on load |
| Everything else | Yes. Exported and saved to `.env`, loaded next run. Shell-exported vars win over `.env` and are saved back |

Do not paste the bot token into `.env`. It will be deleted on the next run.

## How it works

### Architecture: frontend talks only to its own server, bot is the relay

- Dashboard and bot share one control handler: `main.py:_execute_control(action, params, source, engine)`.
- Path A: dashboard -> `_execute_control(..., source="dashboard")`.
- Path B: Telegram -> `_bot_handle_text()` / callback / `web_app_data` -> `_execute_control(..., source="bot" / "bot_callback" / "bot_webapp")`.
- Outbound pushes use Telegram `sendMessage`. Inbound commands use `getUpdates` polling in a daemon thread. No webhook, no inbound port.
- Only the bound chat (`TELEGRAM_CHAT_ID`) is accepted for bot input. Anything from another chat is ignored and logged.

### Engine: history determines state

The engine does not start from a blank state. It seeds history, replays it, and derives regime, signals, FVG, Bollinger family, and the Arc-Length projection from those bars.

- Bollinger family: periods 3 to 60 inclusive, multiplier 2.0, population standard deviation, upper green, lower white, no mid band drawn. The chart family uses BigInt-backed accumulators in JS. `GET /bollinger` returns the same family computed in Python.
- Arc-Length projection: dashed path ahead of the last bar, with gradient fill and an end label (kind, trigger, end price). Scroll-ahead is supported. A poll with unchanged `computed_at` does not replace the held projection.
- FVG tracking, regime classification, and a 13D indicator projection are part of state. See `GET /api/state`, `/fvg`, `/indicators`, `/regime-map`, `/projection`.

State is in memory. Restarting re-seeds history and re-determines state.

### Feed

`FeedClient` tries providers in order and returns the first success. After 5 consecutive failures it advances the symbol chain (for example `BTC-USD` -> `BTCUSD=X`).

| Symbol kind | Chain |
| --- | --- |
| Crypto, `*-USD` | Kraken -> Binance -> CoinGecko -> Yahoo |
| Futures, `*=F` | Stooq -> Yahoo |
| Equities in `SYMBOL_MAP` | Stooq -> Yahoo |
| Everything else | Yahoo |

USDT routing is fixed, not excluded. `USDT-USD` and `USDC-USD` are crypto:

- `_is_crypto` returns true for every `*-USD`, including stablecoins.
- `SYMBOL_FALLBACKS` gives `USDT-USD` the chain `["USDT-USD", "USDTUSD=X"]`, same pattern as `BTC-USD`.
- Binance uses `USDTUSD` / `USDCUSD`. The old code built `USDTUSDT` / `USDCUSDT`, which do not exist. Every other base still uses `<BASE>USDT`, for example `BTCUSDT`.
- CoinGecko uses `tether` / `usd-coin`. The old code queried `usdt` / `usdc`, which do not exist.
- Kraken already used `USDTUSD` / `USDCUSD` correctly.

## Configuration

`run.sh` saves the first 7 vars plus any set `PUSH_*` vars. `main.py` defaults apply when a `PUSH_*` var is unset.

| Variable | Default | Notes |
| --- | --- | --- |
| `TELEGRAM_CHAT_ID` | (empty, prompted once) | Bound chat. Only this chat can control the bot |
| `SYMBOL` | `BTC-USD` | See `SYMBOL_MAP` in `main.py` for supported symbols |
| `UPDATE_INTERVAL` | `30` | Seconds. Must be a positive integer |
| `ENABLE_DASHBOARD` | `1` | `0` disables the dashboard |
| `DASHBOARD_PORT` | `8080` | Must be 1 to 65535. `run.sh` kills any old process listening on it |
| `ENABLE_DASHBOARD_CONTROLS` | `0` | `1` enables controls, requires `DASHBOARD_TOKEN` |
| `DASHBOARD_TOKEN` | (empty, prompted when controls are on) | Sent in body `token` or `X-Dashboard-Token` header |
| `PUSH_ON_SIGNAL` | `1` | Push on signal |
| `PUSH_ON_EXECUTION` | `1` | Push on execution |
| `PUSH_ON_FVG` | `1` | Push on FVG |
| `PUSH_ON_CLOSE` | `1` | Push on close |
| `PUSH_DEDUP_WINDOW_MS` | `5000` | Push dedup window in ms |
| `LOG_LEVEL` | `INFO` | Read by `main.py`. Note: `run.sh` does not save it back to `.env` |

Example `.env` (see `env.txt` in the delivery bundle):

```bash
TELEGRAM_CHAT_ID=
SYMBOL=BTC-USD
UPDATE_INTERVAL=30
ENABLE_DASHBOARD=1
DASHBOARD_PORT=8080
ENABLE_DASHBOARD_CONTROLS=0
DASHBOARD_TOKEN=
PUSH_ON_SIGNAL=1
PUSH_ON_EXECUTION=1
PUSH_ON_FVG=1
PUSH_ON_CLOSE=1
PUSH_DEDUP_WINDOW_MS=5000
```

## Dashboard endpoints

Base is `http://127.0.0.1:<DASHBOARD_PORT>`. The dashboard also works under Cloud Shell Web Preview at `/proxy/<port>/`. All JSON responses include `simulated: true`.

### GET (no auth)

| Endpoint | Returns |
| --- | --- |
| `/` | Dashboard HTML (candlestick, FVG, Arc projection, order ticket, settings) |
| `/health` | `ok`, `ohlcv_count`, `price`, `symbol`, `provider`, `stale`, `engine_initialized` |
| `/api/state` | Full live state: price, regime, tick, signals, OHLCV, projection, orders, settings, FVG, bot log |
| `/miniapp-state` | Same as `/api/state` |
| `/toasts?since=<seq>` | Toasts after `since`, plus `latest_seq` |
| `/signals` | Recent signals and `signal_status` |
| `/ohlcv` | Last 200 bars |
| `/bollinger` | Bollinger family for periods 3 to 60 |
| `/fvg` | FVG list |
| `/indicators?name=RSI` | Indicator series, default `RSI` |
| `/regime-map` | Regime map |
| `/log` | Last 40 log records |
| `/status` | Control handler `status` |
| `/orders` | Control handler `orders` |
| `/settings` | Control handler `settings` |
| `/projection` | Control handler `projection` |
| `/diagnostics` | Signal diagnostics, symbol, price, provider, counts |
| `/handshake` | Liveness only: `ok: true, authenticated: false`. Does not authenticate a user |

There is no `GET /config`, `GET /state`, `GET /probe`, or `GET /symbol`. Those return 404. Use `GET /api/state` for state, `POST /symbol` for symbol changes, and `/probe` via the bot (`/probe` command) or the control handler.

### POST (controls require auth, handshake requires initData)

Controls are opt-in. Without `ENABLE_DASHBOARD_CONTROLS=1` and a matching `DASHBOARD_TOKEN`, `POST /api/control` and the control POSTs below return 403.

| Endpoint | Auth | Notes |
| --- | --- | --- |
| `POST /handshake` | Telegram WebApp `initData` | See Handshake below. No valid signature returns 401 |
| `POST /api/control` | `DASHBOARD_TOKEN` | Body `{action, token, ...params}`. Actions: `symbol`, `pause`, `resume`, `projection`, `test_push`, `order`, `close`, `orders`, `settings`, `apply_settings`, `status`, and the bot command set |
| `POST /projection/refresh` | `DASHBOARD_TOKEN` | Refresh projection |
| `POST /symbol` | `DASHBOARD_TOKEN` | Change symbol |
| `POST /orders`, `POST /order` | `DASHBOARD_TOKEN` | Place simulated order |
| `POST /order/close` | `DASHBOARD_TOKEN` | Close simulated order |
| `POST /reset` | `DASHBOARD_TOKEN` | Reset topological branch, history preserved |
| `POST /settings` | `DASHBOARD_TOKEN` | Apply settings |
| `POST /fvg` | `DASHBOARD_TOKEN` | FVG actions |

### Handshake: verified initData, not trusted body fields

`POST /handshake` verifies Telegram WebApp `initData` per the Telegram docs. It does not trust `user_id` or `username` from the request body.

Verification: parse `initData` as a URL-encoded query string, require `hash` and `auth_date`, reject if `auth_date` is more than 24h old, build `data_check_string` from the other fields sorted by key and joined by newline as `key=value`, compute `secret = HMAC-SHA256(key=b"WebAppData", msg=bot_token)` and `expected = HMAC-SHA256(secret, data_check_string)`, compare with `hmac.compare_digest`. The trusted identity is the `user` field inside the signed `initData`.

- No `initData`, missing `hash`, bad signature, tampered `user`, expired `auth_date`, or no bot token configured all return `401` with `ok: false` and an `error` such as `hash_mismatch`, `auth_date_expired`, `initData_missing`, or `bot_token_not_configured`.
- Valid `initData` returns `200` with `user_id`, `username`, and `first_name` from the verified `user`.
- The bot token for verification comes from `main.py` memory (`_ACTIVE_TOKEN`, `TELEGRAM_BOT_TOKEN_ENV`) or env, never from disk or from `dashboard.py`.
- `GET /handshake` is liveness only. Real auth is `POST /handshake` with signed `initData`.

## Bot commands

Send to the bound chat only. Plain text that is not a command returns a help hint. JSON relay is also accepted: `{"action":"symbol","symbol":"ETH-USD"}`.

```text
/start, /help     Show the welcome message
/status          Current market state and regime
/regime          Detailed regime classification
/signal          Current trading signal
/indicators      13D Hilbert Space projection
/fvg             Fair Value Gap tracking
/chart           Recent signals summary
/projection      Arc-length future price projection
/diagnostics     Full engine diagnostic snapshot
/reset           Reset topological branch (history preserved)
/start_feed      Re-seed 200 bars + resume feed
/stop_feed       Pause the feed
/symbol <PAIR>   Change trading symbol, e.g. /symbol ETH-USD
/pause           Pause the feed
/resume          Resume the feed
/orders          List open simulated orders
/order BUY|SELL [lot] [sl] [tp]   Place simulated order
/close <ticket|all>   Close simulated order(s)
/settings        Show settings
/test_push       Send a test push
/info            Ticker information
/probe           Feed diagnostics
/webapp          Dashboard / Mini App link
/whoami          Show your Telegram ids + bound chat
```

Callback queries use the same handler: `pause`, `order:BUY:0.01:0:0`, `close:all`. `web_app_data` from `Telegram.WebApp.sendData()` is parsed the same way.

## Pushes

Pushes go out via Telegram `sendMessage` to the bound chat. They are gated by the `PUSH_ON_*` vars above and deduplicated in a `PUSH_DEDUP_WINDOW_MS` window (default 5000ms).

## Testing

```bash
bash run.sh --check
```

`--check` compiles `main.py` + `dashboard.py`, validates config, reports, and exits 0. No prompts, no `.env` write, no engine.

Deeper testing is ephemeral and mocked: no real network, no real Telegram, no files kept. The mock harness stubs the feed fetchers and `_http_json`, starts the dashboard on an ephemeral port, and checks the USDT routing (Kraken pair, Binance pair, CoinGecko id, fallback chain) and the handshake (fake initData rejected, tampered initData rejected, expired auth_date rejected, valid signed initData returns the trusted user, spoofed body fields ignored).

## Security notes

- Dashboard binds `127.0.0.1` only. View it via Cloud Shell Web Preview.
- Controls are off unless `ENABLE_DASHBOARD_CONTROLS=1` and `DASHBOARD_TOKEN` are both set.
- Handshake is fail-closed: no bot token configured means `401 bot_token_not_configured`, not an anonymous accept.
- Bot input is bound-chat gated. No allowlist, no per-user auth beyond the bound chat.
- `.env` is mode 600 and gitignored. The bot token is never in it.

## Known limitations

These are current behavior, not TODOs hidden in prose:

- `GET /config`, `GET /state`, `GET /probe`, `GET /symbol` do not exist (404). Use the endpoints in the table above.
- Dashboard GET responses send `Access-Control-Allow-Origin: *`.
- Push dedup window is 5000ms in code. If your Spec pins 800ms, treat 5000ms as the current behavior.
- Bot poll offset is in memory, not persisted. A restart can re-deliver updates the bot already saw.
- This is not a Telegram Mini App. The dashboard is a TWA-like page served locally. It does not load the Telegram WebApp script.

## Limits

- Simulated execution only. No broker, no real orders, no real money.
- No persistence: orders, signals, and bot offset live in memory.
- Feed depends on public provider APIs (Kraken, Binance, CoinGecko, Yahoo, Stooq). If all providers fail for a symbol, the feed returns no data and logs the provider errors.
