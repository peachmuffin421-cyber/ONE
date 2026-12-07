# **Æ Fusion: Single Repo** *(Fixed B)*
Simulated trading engine with a Telegram bot relay and a local dashboard, in three files. No broker, no real fills, no webhook, no external dependencies.

Every order, push, and dashboard response is marked simulated. That is permanent, not a placeholder.

The authoritative spec is `B-fixed.md`. This README is the operator guide for the three code files that implement it. If this README and `B-fixed.md` ever disagree, `B-fixed.md` wins.

This README documents the post-audit updated files. The audit found four defects in `main.py` and fixed them: (1) `_Top` / `_Bott` ignored their `emit_toast` parameter, (2) the Sin/Sine question was left undecided, (3) `PUSH_ON_CLOSE` was dead — no formatter branch and no producer, (4) `_signal` mutated live state before checking the H/L gate. Files 2–3 carry the matching updates: the dashboard keeps `ticket` / `closed` / `idx` on toasts, and `run.sh` validates `PUSH_*` and guards `--check` against stale files. Each fix is marked below.

## Files

| File | What it is |
|---|---|
| `main.py` | Engine, Telegram bot relay, push formatting, feed, indicators, signals, FVG, orders, projection |
| `dashboard.py` | HTTP server plus TWA-like HTML page. Serves the dashboard and the JSON API |
| `run.sh` | Config, validation, prompts, `.env` handling, launcher |
| `B-fixed.md` | Fixed B spec. The buildable spec for this repo |
| `.env` | Your local config. Never committed. Created from `env.txt` |
| `env.txt` | `.env` template with the exact persisted set and defaults |
| `.gitignore` | Keeps `.env`, tokens, bytecode, logs, and temp files out of git |

There is no `app.py`, no `codex.py`, no `worker.js`, no `index.html`, no `requirements.txt`. The code is stdlib only. The parent spec's `python-telegram-bot` requirement does not apply here. Outbound Telegram calls use stdlib `urllib`.

## Quick start

1. Put `main.py`, `dashboard.py`, and `run.sh` in one directory.
2. Copy the template and fill in your chat ID:

```bash
cp env.txt .env
# edit .env: set TELEGRAM_CHAT_ID
```

3. Preflight, no prompts, no `.env` write, no engine:

```bash
bash run.sh --check
```

4. Start the engine in the foreground:

```bash
bash run.sh
```

On first run you are prompted once for `TELEGRAM_CHAT_ID` if it is still empty. On every restart you are prompted for `TELEGRAM_BOT_TOKEN` (hidden). The token is kept in memory for that run only and is never written to `.env` or disk.

5. Open the dashboard:

```
http://127.0.0.1:8080
```

Use your `DASHBOARD_PORT` if you changed it. `main.py` prints the dashboard link at startup when the dashboard is enabled.

Stop with Ctrl+C. `run.sh` runs `main.py` in the foreground with `exec`, so Ctrl+C stops the engine.

## Startup notes

On start, `main.py` seeds the last 200 bars and determines state by replaying every bar through the real tick path. That replay can take about 30 seconds on first start and on `/reset`, `/symbol`, and `/start_feed`. It is not a hang. No orders, toasts, or pushes are emitted during replay. Do not Ctrl+C during it unless you mean to stop the engine. During replay, console `INFO` is suppressed. `WARNING` and above still show, and the ring handler behind `GET /log` still keeps every record.

If the dashboard port is already in use, `run.sh` kills only the process listening on that port before starting, then waits up to 5 seconds for it to exit cleanly before force-killing survivors still listening. It does not kill on `--help` or `--check`, and it does not kill when `ENABLE_DASHBOARD=0`.

## Configuration

### The token rule

- `TELEGRAM_BOT_TOKEN`: never saved. Prompted every session restart, exported in memory for that run only, never written to `.env` or disk, never echoed, never logged. If `.env` ever contains a `TELEGRAM_BOT_TOKEN` line (for example from an old run), `run.sh` strips it on load and never writes it back.
- Everything else in the persisted set below: exported and saved to `.env`, loaded from `.env` next run.
- Shell-exported vars win over `.env`, and are saved back to `.env`.
- `.env` is written with mode `0600`.
- Keys are validated before writing. `run.sh` fails fast with a clear message instead of letting `main.py` crash at import.

### Persisted set

This is the exact Fixed B persisted set. A knob not in this list is not persisted and is not documented as persisted.

| Key | Default | Notes |
|---|---|---|
| `TELEGRAM_CHAT_ID` | (empty) | Your chat ID. Prompted once if missing |
| `SYMBOL` | `BTC-USD` | Must match a key in `main.py` `SYMBOL_MAP` |
| `UPDATE_INTERVAL` | `30` | Engine loop interval, seconds. Positive integer |
| `ENABLE_DASHBOARD` | `1` | `0` or `1` |
| `DASHBOARD_PORT` | `8080` | `1` to `65535` |
| `ENABLE_DASHBOARD_CONTROLS` | `0` | `0` or `1`. When `1`, `DASHBOARD_TOKEN` is required |
| `DASHBOARD_TOKEN` | (empty) | Dashboard write token. Prompted hidden once when controls are on and it is still empty |
| `PUSH_ON_SIGNAL` | `1` | Push gate for signal and alert kinds |
| `PUSH_ON_EXECUTION` | `1` | Push gate for execution kind |
| `PUSH_ON_FVG` | `1` | Push gate for FVG kind |
| `PUSH_ON_CLOSE` | `1` | Push gate for close kind. Live since the audit fix: manual `close_order` is its only producer (see Push). Before the fix this knob was dead — no formatter branch, no producer |
| `PUSH_DEDUP_WINDOW_MS` | `800` | Same `(kind, payload)` key within this window is dropped. Fixed B changed this from `5000` |
| `LOG_LEVEL` | `INFO` | Console only. Must be `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` |
| `ARC_PROJECTION_HORIZON` | `30` | Bars. `main.py` clamps to `4` to `120` |
| `ARC_PROJECTION_DAMPING` | `0.94` | Must parse as a Decimal in `(0, 1)` |
| `MIN_PERIOD_FLOOR` | `3` | Floor for `MIN_PERIOD` in settings validation |
| `MAX_MIN_GAP` | `2` | Minimum gap between `MIN_PERIOD` and `MAX_PERIOD` in settings validation |

`PUSH_*` vars are written and exported only when set, so an unset one keeps whatever `main.py` defaults to. All other persisted vars are written always, with the defaults above applied when still empty. An empty-string value counts as unset for defaults.

`run.sh` validates the push knobs before writing `.env` (audit fix): each `PUSH_ON_*` must be `0`, `1`, `true`, `false`, `yes`, or `no`, and `PUSH_DEDUP_WINDOW_MS` must be a non-negative integer. This matters because `main.py` parses `PUSH_ON_*` leniently — only `1` / `true` / `yes` mean ON, anything else silently means OFF — so without validation a typo like `PUSH_ON_CLOSE=2` would silently disable pushes.

`ARC_PROJECTION_STEP` is read by `main.py` (default `1`) but is not in the persisted set, so `run.sh` does not write it to `.env`. If the shell exported it, it still passes through untouched to `main.py`.

### `run.sh` usage

```bash
bash run.sh [--help] [--check]
```

| Invocation | Behaviour |
|---|---|
| `bash run.sh` | Start the engine in the foreground. Prompts for missing chat ID once, and for the bot token every restart |
| `bash run.sh --help` | Show usage. No prompts, no `.env` write |
| `bash run.sh --check` | Compile `main.py` plus `dashboard.py`, validate config, run the fidelity guard, report, exit `0`. No prompts, no `.env` write, no engine. The fidelity guard fails if the audit fixes are missing (close formatter branch + producer, `_Top` / `_Bott` `emit_toast` gate, dashboard ticket projection), so stale files cannot pass `--check` |

`--check` still validates the new knobs above, since validation is shared with a normal run.

## Dashboard

Binds `127.0.0.1` only, on `DASHBOARD_PORT`. The page at `GET /` is a TWA-like HTML page. It is not a real Telegram Mini App. It loads no `telegram-web-app.js` and calls no `Telegram.WebApp` APIs.

The toast stack renders one labelled line per toast (`✂️ Close #7 — closed #7`, `⚡ Bull BUY #5`, `📐 FVG commit top @ … idx 3`, …) with the raw JSON kept underneath as detail. The `/api/state` toast projection carries `ticket`, `closed`, and `idx` (audit fix), so a close toast arrives at the page with its ticket intact. `/toasts` returns the full toast dicts.

### Reads versus writes

Reads are unauthenticated (loopback only). Writes require the token. This asymmetry is intentional.

Write auth: `POST` control endpoints require `ENABLE_DASHBOARD_CONTROLS=1` AND a matching `DASHBOARD_TOKEN`, supplied in the JSON body as `token` or as the `X-Dashboard-Token` header. Comparison is `hmac.compare_digest`. Failure is HTTP `403` with `{"error": "controls_disabled_or_bad_token"}`.

`POST /handshake` is the only write that does not use `DASHBOARD_TOKEN`. It verifies Telegram `initData` instead (see below).

CORS: `Access-Control-Allow-Origin: *` on JSON responses and on `OPTIONS` (`GET, POST, OPTIONS`; headers `Content-Type, X-Dashboard-Token`). There is no allowlist mode in Fixed B.

### Error convention

- Control actions return HTTP `200` with either `{"ok": true, ...}` or `{"error": "...", ...}`. Domain and validation errors are `200` plus `{"error"}`, never `500`.
- HTTP `403` only for control auth failure.
- HTTP `404` with `{"error": "not_found", "path": ...}` for unknown routes.
- HTTP `401` only for handshake `initData` failure.
- HTTP `500` only for an unexpected server exception in the handler itself, never for a validation error.
- There is no `405` in Fixed B. Any client or test asserting `405` is asserting a behaviour that does not exist.
- Every JSON response carries `"simulated": true`, except the HTML page itself.

### GET endpoints

| Route | Response |
|---|---|
| `GET /`, `/index.html` | TWA-like HTML page. Not a Mini App |
| `GET /health` | `{"ok", "dashboard": "twa-like", "simulated", "bot_relay": "getUpdates-polling", "ohlcv_count", "bars", "price", "symbol", "last_price_update", "stale", "engine_initialized", ...}` |
| `GET /api/state`, `GET /miniapp-state` | Flat state dict: `symbol`, `price`, `signal_status`, `projection`, `orders`, `settings`, `regime_map`, `ohlcv` (200 closes), `indicators` (6 named series, nulls until computed), `recent_signals`, `bollinger_*`, `paused`, `symbols`, ... No `feed`, `aeea`, `seed`, `cs`, or `acoustization` keys |
| `GET /toasts?since=` | `{"toasts", "latest", "first_available", "simulated"}`. Toast buffer history, including toasts whose pushes were gated off |
| `GET /signals` | `{"symbol", "signals", "count", "last_signal_at", "signal_status", "recent", "simulated"}`. `signals` and `recent` are the same list |
| `GET /ohlcv` | `{"bars", "ohlcv", "count", "symbol", "provider", "simulated"}`. `bars` and `ohlcv` are the same list (up to 200) |
| `GET /bollinger` | `{"periods", "mult", "upper_color", "lower_color", "closes", "family", "simulated"}`. Periods 3 to 60, population stdev, multiplier 2.0, close, shift 0, `None` where fewer than `period` closes exist, no mid band drawn, upper green `#00ff88`, lower white `#ffffff`, graded alpha 0.06 (p3) to 0.28 (p60) |
| `GET /fvg` | `{"fvgs", "fvg", "count", "simulated"}`. `fvgs` and `fvg` are the same list of `{"price", "type", "source", "idx"}` |
| `GET /indicators?name=RSI` | `{"name", "series", "count", "simulated"}`. `series` is a list of numbers or `null`, not a bare list. Default `name=RSI` |
| `GET /regime-map` | `{"regime_map", "simulated"}`. Not a bare list. Entries carry `index`, `regime`, `k`, `l`, `premium`, `discount`, `hh`, `ll`. No per-entry m/n in Fixed B |
| `GET /log` | `{"logs", "log", "count", "simulated"}`. `logs` and `log` are the same list |
| `GET /status`, `/orders`, `/settings`, `/projection`, `/diagnostics` | Read-only control results, unauthenticated |
| `GET /handshake` | Liveness only. No auth, no state change |
| `GET /api/control` | Does not exist. `404 not_found`, never `405` |
| Any other `GET` | `404 not_found` |

### POST endpoints

| Route | Auth | Behaviour |
|---|---|---|
| `POST /handshake` | initData, not `DASHBOARD_TOKEN` | Verifies Telegram WebApp `initData`: `secret = HMAC-SHA256(key=b"WebAppData", msg=bot_token)`, `expected = HMAC-SHA256(secret, data_check_string)`, `compare_digest`, `auth_date` present and fresh (up to 86400 s). Success is `200 {"ok", "user_id", "username", "first_name", "initData_present", "simulated"}`. Failure is `401 {"ok": false, "error", "simulated"}`. The trusted identity is the `user` inside signed initData. Body-supplied `user_id` or `username` are never trusted. The bot token lives in `main.py` memory only, never in `dashboard.py` or on disk |
| `POST /api/control` | Token | `{"action", "token", ...params}` goes to `_execute_control`. `token` and `action` are stripped before the remaining body keys are passed as `params`. Actions: the command set below plus `apply_settings`, `apply-settings`, `set_settings`, `fvg_add`, `fvg_clear`. `POST /api/control {action: "fvg_add", ...}` returns `200`, not `404` |
| `POST /projection/refresh` | Token | Recomputes projection, returns `get_projection()` |
| `POST /symbol` | Token | `{"symbol"}` goes to `change_symbol`. Empty symbol returns current-symbol state, not an error |
| `POST /order` | Token | Singular only. `{"side", "lot", "sl", "tp"}` goes to `place_order`. Returns `{"ok", "ticket", "side", "entry", "sl", "tp", "simulated", "note": "SIMULATED - instant fill at last price, no broker"}` |
| `POST /orders` | None | Does not exist in Fixed B. `404 not_found`. The old plural alias is removed |
| `POST /order/close` | Token | `{"ticket"}` or `{"ticket": "all"}` goes to `close_order`. Missing or unparseable ticket is `200 {"error": "ticket_required - use /close <ticket\|all>", "simulated"}`. Never `500` |
| `POST /reset` | Token | Resets the topological branch, preserves history |
| `POST /settings` | Token | `{"action": "apply_settings", ...}` equivalent. Validates ranges. On validation failure returns `200 {"error": "validation", "detail", "simulated"}` |
| `POST /fvg` | Token | `{"action": "clear" \| "delete"}` goes to `fvg_clear`. Otherwise goes to `fvg_add` (`{"price", "type"}`; missing price is `200 {"error": "price_required", "simulated"}`) |
| Any other `POST` (`/step`, `/cs-feedback`, `/encode-syllable`, `/teach`, `/say`, `/crawler-enqueue`, `/notify-aea`, `/fvg/<id>`, ...) | None | `404 not_found`. These are parent-spec routes, not Fixed B routes |

### DELETE endpoints

| Route | Auth | Behaviour |
|---|---|---|
| `DELETE /fvg` | Token | Clears all FVG anchors. `200` `fvg_clear` result |
| `DELETE /orders` | Token | New in Fixed B. Closes all open orders. `200` `close_order(all=True)` result |
| `DELETE /fvg/<id>` | Token | New in Fixed B. Removes the single anchor at index `<id>`. `200` on success, `404 {"error": "fvg_not_found"}` when the index does not exist |
| Any other `DELETE` | None | `404 not_found` |

### Control actions

Exact `_execute_control` inventory: `pause`, `resume`, `help` and `start`, `whoami`, `status`, `symbol`, `projection`, `test_push`, `order`, `close`, `orders`, `settings`, `regime`, `signal`, `indicators`, `fvg`, `chart`, `diagnostics`, `reset`, `start_feed`, `stop_feed`, `probe`, `info`, `webapp`, `webgui`, `mini`, `apply_settings`, `apply-settings`, `set_settings`, `fvg_add`, `fvg_clear`, `health`, `rebuild_yf`. Unknown action is `200 {"error": "unknown_action", "action", "simulated"}`.

## Telegram bot relay

No webhook, no inbound port. Inbound is `getUpdates` polling (outbound HTTPS). Polling uses `getUpdates?timeout=5&offset=<offset>&allowed_updates=[message, edited_message, callback_query]`, on a 2 second loop. Offset is in-memory.

One handler serves both paths: dashboard calls with `source="dashboard"`, Telegram calls with `source="bot"`, `"bot_callback"`, or `"bot_webapp"`.

Only the bound chat (`TELEGRAM_CHAT_ID`) is answered. All other chats are ignored and logged as `bot_ignored` or `bot_callback_ignored`.

### Commands

All via `_execute_control`:

`/start`, `/help`, `/status`, `/symbol [PAIR]`, `/pause`, `/resume`, `/orders`, `/order BUY|SELL [lot] [sl] [tp]`, `/close <ticket|all>`, `/settings`, `/regime`, `/signal`, `/indicators`, `/fvg`, `/chart`, `/projection`, `/diagnostics`, `/reset`, `/start_feed`, `/stop_feed`, `/probe`, `/info`, `/webapp`, `/webgui`, `/mini`, `/whoami`, `/test_push`, `/health`, `/rebuild_yf`, `/fvg_clear`

Rules:

- `/help` and `/start` list every command even when the engine has not started. They never answer "engine not started".
- `/symbol` with no argument is not an error. It returns current symbol state.
- `/symbol <PAIR>` changes symbol via `change_symbol`. On feed failure it returns the translated "no live price" message, not the raw feed error.
- Plain text that is not a `/command` and not JSON returns the help hint. It is never treated as a command.
- JSON relay is accepted via Telegram text and via `POST /api/control`, for example `{"action": "symbol", "symbol": "ETH-USD"}`.
- Callback queries with `data` like `pause`, `order:BUY:0.01:0:0`, or `close:all` are normalised to `/...` text and funnelled through the same parser. There is no second parser.
- WebApp data (`message.web_app_data.data`, a JSON string from `Telegram.WebApp.sendData()`) is parsed as JSON relay with `source="bot_webapp"`.

## Engine

### Indicators, m/n, regime

13 normalised indicators plus Ichimoku (`IHKk` and `IHKt`) in the `iA`, `cA`, `kA`, `lA` matrices (13 by `X_PERIOD - Y_START`).

Thresholds are exact `Fraction`s: `F = 200/3`, `G = 100/3`, `GF_TOLERANCE = 40/15`, so `F+GF` is about `69.33` and `G-GF` is about `30.67`.

`m` counts indicators above `F+GF`. `n` counts indicators below `G-GF`. Regime is derived from `Regime[]`, `Premium` and `Discount`, `HH` and `LL`, and the `k` and `l` flags (see `get_regime_map`).

Defaults: `MAX_PERIOD` 60, `MIN_PERIOD` 3, `X_PERIOD = MAX_PERIOD + 2`, `Y_START = MIN_PERIOD - 2`.

Indicator display rule: internal matrices may still initialise to `50.0`, but no API response may expose a placeholder `50.0` as a reading. `get_indicator_series(name, count)` returns `None` (JSON `null`) for any cell that `_normalize` has not computed from real bars. Only computed cells return numbers. `GET /indicators` therefore returns `null`s until enough real bars exist. No `100.0`, no `50.0` placeholder, no synthetic fill. `50.0` remains vote-neutral in `m` and `n`, so the null contract changes display, not vote behaviour.

### Signal gating

A signal fires only when the H/L gate holds: `m >= 12` or `n >= 12`. `get_signal_status` reports `condition_met` from the same gate. No `NEUTRAL` signal is ever recorded, toasted, or counted. `signal_history` entries carry `{kind, tick, price, type, regime}`. `signal_count` counts gated signals only. Audit fix: `_signal` checks the gate *before* mutating any live-signal state — a below-gate call leaves `signal` untouched instead of stranding a live `signal = price` with no record, which used to block further Goe/Toe evaluation.

### FVG

Engine anchors live in `state.BL[]` plus `state.BL_type[]` (`"top"` is blue, `"bott"` is red). `state.FVG` counts anchors, starting at `-1`. `GET /fvg` returns each anchor as `{"price", "type", "source", "idx"}`. Manual anchors (via API) are merged into the same list with `"source": "manual"`. Maintenance removes an anchor when price crosses it under the existing `A` and `B` conditions. `fvg_clear` removes all manual plus engine anchors. Audit fix: `_Top` / `_Bott` honour their `emit_toast` parameter — the anchor commit is unconditional (state), only the `fvg` toast is gated. Dispatch subblocks call them with `emit_toast=False` because they already emitted their execution toast for the same event.

### Orders (simulated)

In-memory `orders[]` with incrementing `ticket` from 1. `place_order(side, lot, sl, tp)` fills instantly at last price, marks `has_open_long` or `has_open_short`, and sets `lOrder_id` or `kOrder_id`. `close_order(ticket)` and `close_order(all=True)` set `closed_at` and `close_price`, and clear open flags and trailing state. `list_orders` returns open orders only, each with live `pnl`. Audit fix: a manual `close_order` emits exactly one toast, of kind `close` (see Push). Engine `_A()` / `_B()` closes keep their execution toasts and do not also emit a close toast for the same close.

No `volume` field. No `order` wrapper object with `status` in the single-repo order response. Order responses are `{"ok", "ticket", "side", "entry", "sl", "tp", "simulated", "note"}`.

### Projection

Fixed B documents the projection that exists. It does not claim `P_arc = s/r`, and it does not add `s`, `r`, `P_arc`, or `deviation` fields.

- `ARC_PROJECTION_HORIZON` default 30, clamped to `4` to `120`.
- `ARC_PROJECTION_DAMPING` default `0.94`, must parse as `Decimal` in `(0, 1)`.
- Branch by regime:
  - `trend` (`sTrend` and `tTrend`): linear slope from last up to 10 closes.
  - `volatile` (`sVolatile` and `tVolatile`): damped cosine around the Premium and Discount centre (fallback: ATR amplitude around current price).
  - `range` (everything else): cosine around `signal_now` with amplitude `price_now - signal_now`.
- Cosine is the exact-`Fraction` Taylor implementation (`_rational_cos`).
- `GET /projection` returns `{"symbol", "path", "meta", "computed_at", "current_price", "signal_level", "regime", "trigger", "simulated"}`. `meta` carries `kind`, `horizon`, `price_now`, `signal_now`, `regime`, `slope`, `amplitude`, `center`, `damping`, `provider`.

The Fusion `P_arc = s/r` projection (damping `D=0.01`, `X_period=300`) is explicitly out of scope for Fixed B. If it is ever built, it is a new endpoint and field set, not a silent replacement of this one.

### Bollinger

`GET /bollinger` (Python) and the chart family (JS) implement the same formula: periods 3 to 60 inclusive, population standard deviation, multiplier 2.0, close, shift 0, `None` where fewer than `period` closes are available, no mid band drawn, upper green `#00ff88`, lower white `#ffffff`, graded alpha 0.06 (p3) to 0.28 (p60). The Python endpoint uses float64. The JS chart may use `BigInt` accumulators. That is an implementation detail: the two must agree within `1e-9` per band point.

### Feed, symbols, USDT routing

Feed chain, in exact order:

- Crypto (`*-USD`): Kraken, then Binance, then CoinGecko, then Yahoo.
- Equities and futures (`=F`, plain tickers): Stooq, then Yahoo.
- FX and indices (`=X`, `^...`): Yahoo.

USDT routing must stay fixed:

- `USDT-USD` and `USDC-USD` are crypto (`_is_crypto` is ends with `-USD`).
- Kraken pair: `USDTUSD` and `USDCUSD`.
- Binance: `USDTUSD` and `USDCUSD`. Never `USDTUSDT` or `USDCUSDT`.
- CoinGecko ids: `tether` and `usd-coin`. Never `usdt` or `usdc`.

History seed is 200 bars, replayed through the real tick path (`_replay_history_locked`). No synthetic bars, no random walk, no fallback synthetic. If fewer than `MIN_HISTORY_WINDOW` (52) usable bars arrive, the engine keeps them and initialises organically with `insufficient_history`. It never invents bars.

Symbol chain: `SYMBOL_FALLBACKS` (for example `USDT-USD` to `[USDT-USD, USDTUSD=X]`) is tried in order on feed failure.

## Push

One signal event goes through one toast path (`_emit_toast`). There is no second toast for the same event.

`_format_push_message` is the single push gate:

| Kind | Gate |
|---|---|
| `signal` | `PUSH_ON_SIGNAL` |
| `execution` | `PUSH_ON_EXECUTION` |
| `fvg` | `PUSH_ON_FVG` |
| `close` | `PUSH_ON_CLOSE` |
| `alert` | `PUSH_ON_SIGNAL` |

`_telegram_push` drops `None` formatter results (no send). With `PUSH_ON_SIGNAL=0`, a signal event produces zero Telegram sends. With `PUSH_ON_SIGNAL=1`, exactly one send. No `alert` toast exists for the same event.

Close kind (audit fix): the single producer of kind `close` is the manual `close_order` (dashboard Close button, `/close`, `POST /order/close`, `DELETE /orders`). It is gated by `PUSH_ON_CLOSE` in `_format_push_message`, which has a real `close` branch — before the fix the gate ran but the formatter fell through to `None`, so a close toast could never produce a push. Engine `_A()` / `_B()` closes are not close-kind producers; they keep their execution toasts.

Sin/Sine (audit decision): no Sin/Sine toast is emitted in Fixed B. The `sin` / `sine` entries in the alert CS map, formatter, and dedup key are reserved forward-compatible support — they keep working if a future spec decision re-enables them — but they have no producer today. The FF Sin.-vs-Sine. distinction is preserved as the `Sig.` vs `Sign.` log lines in `_on_goe` / `_on_toe`. Emitting a Sin/Sine toast alongside the signal toast would break the one-toast-per-signal-event rule above, so the FF's `OnGaurd(-1)` edge-case Sin/Sine block was deliberately not ported as a second toast producer.

Dedup: same `(kind, payload)` key within `PUSH_DEDUP_WINDOW_MS` (default `800`) is dropped.

Toasts still land in the dashboard toast buffer even when pushes are off. That is dashboard history, not a Telegram send.

## Persistence and limits

Persisted across restarts: the `.env` set in the Configuration section above.

In-memory only, lost on restart: bot offset, toasts, orders, manual FVGs, and settings. A restart re-polls from offset 0. Telegram dedups by `update_id` on the server side. The bot must not act twice on the same `update_id` if offsets are ever persisted in future. For Fixed B, in-memory is the documented behaviour.

## Security notes

- `TELEGRAM_BOT_TOKEN` is never written to `.env`, never echoed, never logged.
- `.env` is gitignored and written with mode `0600`. See `.gitignore`.
- Dashboard reads are unauthenticated because the server binds loopback only. Do not expose the dashboard port beyond loopback without adding auth in front of it.
- Dashboard writes require `ENABLE_DASHBOARD_CONTROLS=1` plus a matching `DASHBOARD_TOKEN`.
- Handshake trusts only the `user` inside signed `initData`. Body-supplied `user_id` or `username` are never trusted.
- Only the bound `TELEGRAM_CHAT_ID` is answered. Other chats are ignored and logged.

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| `run.sh --check` exits `2` on a knob | A config value failed validation. Check the message: `LOG_LEVEL` must be one of the five names, `ARC_PROJECTION_DAMPING` must parse as a Decimal in `(0, 1)`, horizon, floor, and gap must be non-negative integers, port must be `1` to `65535`, booleans must be `0` or `1`. An empty value counts as unset and takes the default |
| `run.sh --check` exits `2` on a `PUSH_*` value | `PUSH_ON_*` must be `0`, `1`, `true`, `false`, `yes`, or `no`; `PUSH_DEDUP_WINDOW_MS` must be a non-negative integer. `2`, `on`, or `True` are rejected (see Configuration) |
| `run.sh --check` exits `2` with `check FAIL: ... audit ...` | The fidelity guard found a stale file: the `main.py` / `dashboard.py` in the directory is missing one of the audit fixes. Replace it with the updated file and re-run `--check` |
| Port still in use | Another process is listening on `DASHBOARD_PORT`. `run.sh` kills only the listener on that port. If it survives, stop it manually or set a different `DASHBOARD_PORT` |
| Dashboard says controls disabled or bad token | `ENABLE_DASHBOARD_CONTROLS` must be `1` and `DASHBOARD_TOKEN` must match, in the JSON body as `token` or as the `X-Dashboard-Token` header |
| `POST /orders` returns `404` | Correct. The old plural alias was removed in Fixed B. Use `POST /order` (singular) |
| `GET /api/control` returns `404` | Correct. That route does not exist. Use `POST /api/control` |
| `POST /order/close` with no ticket returns `200` with an error | Correct. Missing or unparseable ticket is `200 {"error": "ticket_required ..."}`, never `500` |
| No live price after `/symbol <PAIR>` | Feed failure. The bot returns the translated "no live price" message. Check the symbol is in `SYMBOL_MAP`, check the feed chain, and try `/probe` |
| Long pause at startup, no output | History replay, up to about 30 seconds. Not a hang. No orders, toasts, or pushes are emitted during replay |
| Orders, toasts, or manual FVGs gone after restart | Expected. They are in-memory only (see Persistence and limits) |
| `LOG_LEVEL=WARNING` still shows warnings | Expected. `LOG_LEVEL` controls the console handler only, and `WARNING` and above always show. During replay, only console `INFO` is suppressed |

## Verification

`B-fixed.md` section 10 lists the acceptance checks for the fixed code files, run with a mock harness (no network, no Telegram): signal gate, push gate, indicator nulls, Bollinger agreement within `1e-9`, endpoint codes (including `POST /orders` to `404`, `DELETE /orders` to `200`, `DELETE /fvg/<id>` to `200` or `404 fvg_not_found`, `GET /api/control` to `404`, `POST /api/control {action: "fvg_add"}` to `200`, `POST /order/close` with no ticket to `200` with `ticket_required`), handshake (`401` for fake `initData`, `200` with the `user` from inside signed initData), USDT routing strings, `run.sh --check` (exit `0`, no prompt, no `.env` write, no engine; `LOG_LEVEL` and `ARC_*` round-trip through `.env`), dedup within `800 ms` to one send, and no `405` anywhere.

Audit checks, same harness: `_Top(False)` / `_Bott(False)` commit the anchor without toasting; below-gate `_signal` leaves `signal == 0` while above-gate still fires; `close_order` emits one `kind="close"` toast and the `close` formatter is gated by `PUSH_ON_CLOSE`; `_state()` carries `ticket` / `closed` / `idx` on toasts; `run.sh --check` fails on `PUSH_ON_CLOSE=2` and on stale `main.py` / `dashboard.py`.

## Explicitly NOT in Fixed B

Fixed B does not claim, implement, or expose any of the following. This is a scope decision, not an omission:

- Parent 17-file bundle: `app.py`, `worker.js`, `index.html`, `index.htm`, Cloudflare Worker or Heroku deployment, `wrangler.toml`, `app.json`.
- `python-telegram-bot` (stdlib `urllib` instead).
- Header auth: `X-Telegram-Init-Data` on every request, `REQUIRE_AUTH`, `RELAY_KEY`, allowlist or ban logic, `X-Relay-Key`.
- Codex seed loop, `codex.py`, `prime` to `lattice` to `Hopf` to `s2=r2` to `DbZ` to `I` to `SelfEvolution`, `SelfEvolution`, `DbZ`, quaternion or Hopf internals, CRT or continued fractions, `s2` or `r2` coherence fields.
- Lingoso Cs, phoneme or syllable encoder, `cs_feedback`, `cs-state`, `encode-syllable`, `teach` or `say`, crawler, crawler-enqueue, `_hash_to_fraction`, hash-derived `x`.
- Acoustization (`frequency`, `amplitude`, `type`, `source`), sound.
- Ordered feed, `feed.ordered`, exactly-once drain, `format_aea`.
- Fusion projection `P_arc = s/r` (see Projection above).
- Parent order shape (`volume`, `order: {...status}`), parent `/miniapp-state` shape (`feed`, `aeea`, `seed`, `cs`, `acoustization`), parent endpoint inventory (`/step`, `/teach`, `/say`, `/seed`, `/seed-state`, `/trajectory`, `/proof-trace`, `/symbols`, `/feed`, `/codex`, `/aea-history`, `/aea-notification`, `/notify-aea`, `/cs-feedback`).
- A real Telegram Mini App. The dashboard is a TWA-like page served from `127.0.0.1`. It loads no `telegram-web-app.js` and calls no `Telegram.WebApp` APIs. `Telegram.WebApp.sendData()` is referenced only in a comment explaining the `web_app_data` inbound path.
- Sin/Sine toast emission. Reserved CS glyphs only (see Push). The FF Sin.-vs-Sine. distinction is log-only in Fixed B.
