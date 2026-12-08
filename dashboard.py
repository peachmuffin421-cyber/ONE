# Æ Fusion — Single Repo (Fixed B) — dashboard.py
# POST-AUDIT FIXES (audit follow-up, this file):
#  1. fvg_clear now clears ENGINE anchors too (BL/BL_type/FVG/bL) via
#     _clear_engine_fvg_anchors(), so DELETE /fvg and POST /fvg clear
#     really clear all anchors - the old code cleared manual anchors
#     only while claiming to clear all.
#  2. fvg_add rejects a non-numeric price (invalid_price) and normalises
#     type "bottom" -> "bott".
#  3. GET /toasts?since=<non-integer> now returns 400 invalid_since
#     instead of silently falling back to the last 40 toasts.
# AUDIT FIX (File 2): _state() toast projection now carries
# "ticket" / "closed" / "idx", so the kind="close" toast added in
# main.py (File 1) survives /api/state with its ticket intact
# instead of arriving ticket-less. toastStack renders a
# human-readable label per toast kind (close included); the raw
# JSON is kept as detail underneath.
# Fixed B changes (see B-fixed.md §7, Appendix): remove the POST /orders
# alias (POST /order is singular only; POST /orders -> 404 not_found);
# add DELETE /orders (closes all open orders) and DELETE /fvg/<id>
# (removes the single anchor at merged-list index <id>); keep 404 for
# unknown routes (there is no 405 anywhere); keep 200 + {"error"} for
# domain / validation errors; document the read-vs-write auth asymmetry
# in a comment. Everything else is unchanged from the uploaded dashboard.py.
# ============================================================
# UPDATED VERSION - dashboard.py - BB family + Arc-Length restored
# Fix 1 (kept): JS \' escapes that Python's """ string was eating.
# Fix 2 (kept): Proxy-aware API_BASE - /proxy/8080 without trailing
#        slash no longer fetches /proxy/api/state -> 404.
# Fix 3 (this version): BB family restored to original spec.
#        - Default ON (was OFF, so it looked missing on load).
#        - BigInt-backed accumulators, population sd, dev=2,
#          final Math.sqrt only is float64.
#        - Graded alpha 0.06 at p3 -> 0.28 at p60, upper green
#          rgba(0,255,136,a), lower white rgba(255,255,255,a).
#        - Cache by bars ref + last timestamp + last close.
#        - Skips null / zero closes. Y-range includes family extremes.
# Fix 4 (this version): Arc-Length projection restored to original.
#        - Default ON. Dashed purple path ahead of last bar, with
#          soft gradient fill + end-label (kind / trigger / end price).
#        - True forward bars, not squeezed into 35% of width.
#        - Scroll-ahead: offsetBars in [-path.length, 0], seam marker
#          at real / projected boundary, drag / buttons to reach TP.
#        - computed_at gating: a poll with unchanged computed_at does
#          NOT replace the held projection.
# Fix 7: FULL-RANGE viewport (original) + projection cannot hide silently.
#        Old file: viewLen=bars.length (200 squashed) + offset in [-fwd,0] only,
#        so you could not scroll back to bar 0, and projection at offset 0 was
#        off-screen with no hint. New: rightEdge=totalBars-offsetBars,
#        leftEdge=rightEdge-visibleBars, offset in [-fwd, totalBars-visibleBars].
#        You can go from first bar (|< First) to projection endpoint (Show ARC).
#        visibleBars=80 default, Zoom -/+ 20..200. Long-press drag uses same range.
#        Projection: lineWidth 2 + solid underlay, off-screen badge when it is
#        to the right, empty-path message when path is []. Auto-scroll on first
#        load still jumps to Show ARC so line is visible immediately.
# No mock-live claim: verification is ephemeral-session only -
# py_compile + static API_BASE check + pure-function BB parity.
# To use: rename to dashboard.py
# ============================================================
# dashboard.py - UPDATED: chart + preview-disconnect fixes
#  - JS uses relative API_BASE (works at / and at /proxy/8080/ etc.)
#  - fetchState has in-flight guard so a slow poll cannot pile up
#  - drawChart guards missing/non-array S.ohlcv instead of blank canvas
#  - HTTP/1.1 keep-alive + BrokenPipe/ConnectionReset guards on all wfile writes
#  - No engine / signal / FVG / projection logic changed
"""Local TWA-like dashboard for the single-repo engine (dashboard.py).

Binds 127.0.0.1 only. View via Cloud Shell Web Preview.
- GET / -> AE Fusion TWA UI (Seedling x AEEA layout, Fixed B wiring only: /api/state, /api/control, /fvg, /order). AEI seed/sound/Lingoso cards stay WAITING - not in Fixed B.
- GET /api/state -> live state: price, regime, tick, m/n, signal, OHLCV, projection, orders, settings, FVG, bot log, simulated:true
- GET /health -> {"ok":true,"dashboard":"twa-like","simulated":true,"bot_relay":"getUpdates-polling"}
- POST /api/control -> {action, token, ...params} via main.py:_execute_control when available.
  Actions: symbol, pause, resume, projection, test_push, order, close, orders, settings, apply_settings, status.
- Original TWA compat: GET /toasts /signals /ohlcv /fvg /indicators /regime-map /miniapp-state /log /status /orders /settings /projection /diagnostics
- Controls opt-in: ENABLE_DASHBOARD_CONTROLS=1 + DASHBOARD_TOKEN. Without both, POST /api/control returns 403.
- Fixed B (B-fixed \u00a77.1, read-vs-write auth asymmetry, intentional and stated
  here, not hidden): GET reads are unauthenticated by design - the server binds
  127.0.0.1 only. Writes (POST / DELETE control endpoints) require
  ENABLE_DASHBOARD_CONTROLS=1 AND a matching DASHBOARD_TOKEN (body `token` or
  `X-Dashboard-Token` header, hmac.compare_digest); failure -> 403
  {"error": "controls_disabled_or_bad_token"}. POST /handshake is the only write
  that does NOT use DASHBOARD_TOKEN (it verifies Telegram initData instead).
- Fixed B routes: POST /order is singular only - POST /orders -> 404 not_found.
  DELETE /orders closes all open orders. DELETE /fvg/<id> removes the single
  anchor at merged-list index <id> (GET /fvg order: engine anchors, then
  manual); unknown id -> 404 {"error": "fvg_not_found"}. Unknown routes ->
  404 {"error": "not_found"}. There is no 405 anywhere. Domain / validation
  errors are 200 + {"error"}, never 500.
Direct to server in this session. No Telegram WebApp script, no external backend.
Execution is SIMULATED everywhere: no broker, no MT4 OrderSend, instant fill at last price.
"""
import hashlib, hmac, json, os, re, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime
from decimal import Decimal

ENGINE = None
CONTROLS_ENABLED = False
DASHBOARD_TOKEN = ""
PAUSED = {"paused": False}
SYMBOL_MAP = {}
MANUAL_FVG = []
# Bollinger family: 58 periods, 3..60 inclusive, multiplier 2.0.
# Upper bands are green, lower bands are white. No mid band is drawn.
BOLLINGER_PERIODS = list(range(3, 61))
BOLLINGER_MULT = 2.0
BOLLINGER_UPPER_COLOR = "#00ff88"
BOLLINGER_LOWER_COLOR = "#ffffff"

def _bollinger_family(closes):
    """Return {period: [{upper, lower} | None, ...]} for periods 3..60.

    Population standard deviation, multiplier 2.0. ``None`` where fewer
    than ``period`` closes are available. Pure function, no engine
    dependency, so it is unit-testable standalone. This powers
    GET /bollinger only. The drawn chart family is computed in JS with
    BigInt accumulators (original spec) - see computeBollingerFamily().
    """
    out = {}
    n = len(closes or [])
    for period in BOLLINGER_PERIODS:
        series = []
        for i in range(n):
            if i < period - 1:
                series.append(None)
                continue
            w = list(closes[i - period + 1:i + 1])
            m = sum(w) / period
            var = sum((x - m) ** 2 for x in w) / period
            sd = var ** 0.5
            series.append({"upper": m + BOLLINGER_MULT * sd,
                           "lower": m - BOLLINGER_MULT * sd})
        out[period] = series
    return out

def _dec_to_float(v):
    try:
        if isinstance(v, Decimal):
            return float(v)
        return float(v)
    except Exception:
        try:
            return float(str(v))
        except Exception:
            return 0.0

def _main_module():
    try:
        import __main__ as m
        return m
    except Exception:
        return None

def _bot_token_for_handshake():
    """Bot token for initData verification. Lives in main.py memory only,
    never in dashboard.py / disk. Returns "" when not configured."""
    m = _main_module()
    for attr in ("_ACTIVE_TOKEN", "TELEGRAM_BOT_TOKEN_ENV"):
        try:
            v = getattr(m, attr, "") if m is not None else ""
            if v:
                return str(v).strip()
        except Exception:
            pass
    try:
        v = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        if v:
            return v
    except Exception:
        pass
    return ""

def _verify_telegram_init_data(init_data, bot_token, max_age_s=86400):
    """Verify Telegram WebApp initData (core.telegram.org/bots/webapps).

    initData is a URL-encoded query string: query_id=...&user={...}&
    auth_date=...&hash=...  data_check_string is the other fields sorted
    by key, joined by "\n" as `key=value`. secret = HMAC-SHA256(key=
    b"WebAppData", msg=bot_token). expected = HMAC-SHA256(secret,
    data_check_string).hexdigest().

    Returns (user_dict_or_None, error_or_None). Never trusts user_id /
    username from the request body: the only trusted identity is the
    `user` field inside the signed initData.
    """
    if not init_data or not isinstance(init_data, str):
        return None, "initData_missing"
    if not bot_token:
        return None, "bot_token_not_configured"
    try:
        params = dict(urllib.parse.parse_qsl(init_data, keep_blank_values=True))
    except Exception:
        return None, "initData_unparseable"
    recv_hash = params.pop("hash", None)
    if not recv_hash:
        return None, "hash_missing"
    try:
        auth_date = int(params.get("auth_date", "0") or 0)
    except Exception:
        return None, "auth_date_invalid"
    if auth_date <= 0:
        return None, "auth_date_missing"
    if abs(int(time.time()) - auth_date) > max_age_s:
        return None, "auth_date_expired"
    data_check_string = "\n".join(f"{k}={params[k]}" for k in sorted(params.keys()))
    secret = hmac.new(b"WebAppData", bot_token.encode(), hashlib.sha256).digest()
    expected = hmac.new(secret, data_check_string.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, recv_hash):
        return None, "hash_mismatch"
    try:
        user = json.loads(params.get("user", "") or "{}")
    except Exception:
        return None, "user_invalid"
    if not isinstance(user, dict) or "id" not in user:
        return None, "user_missing"
    return user, None

def _bot_log_list():
    m = _main_module()
    try:
        if m is not None and hasattr(m, "_BOT_LOG"):
            return list(getattr(m, "_BOT_LOG"))
    except Exception:
        pass
    return []

def _toast_list():
    m = _main_module()
    try:
        if m is not None and hasattr(m, "_TOAST_BUFFER"):
            return list(getattr(m, "_TOAST_BUFFER"))
    except Exception:
        pass
    return []
def _toast_state(since=None):
    all_toasts = _toast_list()
    m = _main_module()
    try:
        latest = int(getattr(m, "_TOAST_SEQ", 0) or 0) if m is not None else 0
    except Exception:
        latest = 0
    try:
        first_avail = int(getattr(m, "_TOAST_FIRST_AVAILABLE_SEQ", 0) or 0) if m is not None else 0
    except Exception:
        first_avail = 0
    if not first_avail and all_toasts:
        try: first_avail = int(all_toasts[0].get("seq", 0) or 0)
        except Exception: first_avail = 0
    if not latest and all_toasts:
        try: latest = int(all_toasts[-1].get("seq", 0) or 0)
        except Exception: latest = 0
    if since is not None:
        try:
            s = int(since)
            filtered = [t for t in all_toasts if int(t.get("seq", 0) or 0) > s]
        except Exception:
            filtered = all_toasts[-40:]
    else:
        filtered = all_toasts[-40:]
    return {"toasts": filtered, "count": len(filtered), "latest_seq": latest, "first_available_seq": first_avail, "simulated": True}
def _live_symbol():
    try:
        if ENGINE is not None:
            feed = getattr(ENGINE, "feed", None)
            if feed is not None and hasattr(feed, "active_symbol"):
                s = str(feed.active_symbol() or "").strip()
                if s: return s
    except Exception: pass
    try:
        m = _main_module()
        if m is not None and getattr(m, "SYMBOL", ""):
            return str(getattr(m, "SYMBOL"))
    except Exception: pass
    return "BTC-USD"

def _log_list():
    m = _main_module()
    try:
        if m is not None and hasattr(m, "_LOG_BUFFER"):
            return list(getattr(m, "_LOG_BUFFER"))[-40:]
    except Exception:
        pass
    return []

def _fvg_list():
    out = []
    try:
        if ENGINE is not None:
            st = ENGINE.state
            for i, p in enumerate(list(getattr(st, "BL", []))):
                t = st.BL_type[i] if i < len(getattr(st, "BL_type", [])) else "top"
                out.append({"price": str(p), "type": str(t), "source": "engine", "idx": i})
    except Exception:
        pass
    for f in list(MANUAL_FVG):
        out.append(dict(f))
    return out

def _delete_fvg_at(idx):
    """Delete the FVG anchor at merged-list index ``idx`` (B-fixed \u00a77.4).

    ``idx`` is the position in the list ``GET /fvg`` returns (engine anchors
    first, then manual anchors) - NOT the per-anchor stored ``"idx"`` field,
    which for manual anchors is its position in MANUAL_FVG at insertion time
    and can differ from the merged position when engine anchors exist.
    Engine anchors are removed the same way engine maintenance removes them
    (``BL.pop`` + ``BL_type.pop`` + ``FVG -= 1``); manual anchors are removed
    from MANUAL_FVG. Returns the removed entry, or ``None`` when ``idx`` is
    out of range.
    """
    try:
        n_engine = 0
        if ENGINE is not None:
            n_engine = len(list(getattr(ENGINE.state, "BL", []) or []))
        if idx < 0:
            return None
        if idx < n_engine:
            st = ENGINE.state
            price = st.BL[idx]
            typ = st.BL_type[idx] if idx < len(getattr(st, "BL_type", [])) else "top"
            st.BL.pop(idx)
            if idx < len(st.BL_type):
                st.BL_type.pop(idx)
            try:
                st.FVG -= 1
            except Exception:
                pass
            return {"price": str(price), "type": str(typ), "source": "engine", "idx": idx}
        manual_pos = idx - n_engine
        if 0 <= manual_pos < len(MANUAL_FVG):
            return MANUAL_FVG.pop(manual_pos)
        return None
    except Exception:
        return None


def _ohlcv_list(limit=200):
    out = []
    try:
        if ENGINE is not None:
            for row in list(getattr(ENGINE, "ohlcv_history", []))[-limit:]:
                out.append({"open": _dec_to_float(row.get("open")), "high": _dec_to_float(row.get("high")), "low": _dec_to_float(row.get("low")), "close": _dec_to_float(row.get("close")), "volume": _dec_to_float(row.get("volume", 0)), "timestamp": str(row.get("timestamp", "")), "provider": str(row.get("provider", ""))})
    except Exception:
        pass
    return out

def _state():
    eng = ENGINE
    if eng is None:
        return {"error": "engine not started", "simulated": True}
    st = eng.state
    try: idx = st.Z - (st.y + 1)
    except Exception: idx = -1
    regime = st.Regime[idx] if 0 <= idx < len(st.Regime) else "Unknown"
    try: sig = eng.get_signal_status()
    except Exception: sig = {}
    if not isinstance(sig, dict): sig = {}
    try: proj = eng.get_projection()
    except Exception: proj = {"path": [], "meta": {}}
    try: orders = eng.list_orders()
    except Exception: orders = []
    try: settings = eng.get_settings()
    except Exception: settings = {}
    try: regime_map = eng.get_regime_map()
    except Exception: regime_map = []
    ohlcv = _ohlcv_list(200)
    hist = [r["close"] for r in ohlcv]
    indicators = {}
    try:
        for name in ("RSI", "CCI", "Stochastic", "ADX", "Momentum", "MFI"):
            try: indicators[name] = eng.get_indicator_series(name, 80)
            except Exception: indicators[name] = []
    except Exception: pass
    recent = []
    try:
        def _sig(x):
            if isinstance(x, dict): return {"kind": "signal", "tick": x.get("tick"), "price": str(x.get("price", "")), "type": str(x.get("type", "")), "regime": str(x.get("regime", ""))}
            return {"kind": "signal", "tick": getattr(x, "tick", None), "price": str(getattr(x, "price", "")), "type": str(getattr(x, "type", ""))}
        recent = [_sig(x) for x in list(getattr(st, "signal_history", []) or [])[-20:]]
    except Exception: pass
    toasts = _toast_list()
    for t in toasts[-20:]:
        # AUDIT FIX (File 2): carry "ticket" / "closed" / "idx".
        # Previously a close toast (kind="close", ticket + closed
        # list) was projected here without those fields, so the
        # dashboard showed the close with no ticket. Same for the
        # FVG toast's idx. /toasts already returns full dicts;
        # only this /api/state projection was lossy.
        try: recent.append({"kind": t.get("kind", ""), "tick": t.get("tick", ""), "price": str(t.get("price", "")), "event": t.get("event", ""), "reason": t.get("reason", ""), "sub": t.get("sub", ""), "type": t.get("type", ""), "action": t.get("action", ""), "seq": t.get("seq", ""), "ticket": t.get("ticket", ""), "closed": t.get("closed", ""), "idx": t.get("idx", "")})
        except Exception: pass
    def _fseries(attr):
        try: return [float(x) for x in list(getattr(st, attr, []) or [])]
        except Exception: return []
    premium_series = _fseries("Premium"); discount_series = _fseries("Discount")
    def _f_at(arr, i):
        try: return float(arr[i]) if 0 <= i < len(arr) else 0.0
        except Exception: return 0.0
    sig_count = len(getattr(st, "signal_history", []) or [])
    try: last_signal_at = str(getattr(st, "last_signal_at", "") or "")
    except Exception: last_signal_at = ""
    live_sym = _live_symbol(); fl = _fvg_list()
    return {"symbol": live_sym, "price": str(getattr(st, "price", "")), "regime": str(regime), "tick": int(getattr(st, "tick", 0)),
        "m_count": int(sig.get("m_count", 0)), "n_count": int(sig.get("n_count", 0)), "h": int(sig.get("h_bar", 0)),
        "signal": str(getattr(st, "signal", "")), "signal_level": str(getattr(st, "signal", "")), "signal_status": sig,
        "provider": str(getattr(st, "last_provider", "")), "bars": len(ohlcv), "bar_close_count": int(getattr(st, "bar_close_count", 0)),
        "signals": sig_count, "signal_count": sig_count, "ohlcv_count": len(ohlcv), "last_signal_at": last_signal_at,
        "history": hist, "ohlcv": ohlcv, "projection": proj, "orders": orders, "settings": settings,
        "fvg": fl, "fvgs": fl, "fvg_anchors": fl, "regime_map": regime_map, "indicators": indicators,
        "premium_series": premium_series, "discount_series": discount_series, "Premium": premium_series, "Discount": discount_series,
        "recent": recent, "recent_signals": recent, "bot_log": _bot_log_list(), "bot_relay": "getUpdates-polling",
        "bollinger_periods": list(BOLLINGER_PERIODS), "bollinger_count": len(BOLLINGER_PERIODS), "bollinger_mult": BOLLINGER_MULT,
        "bollinger_upper_color": BOLLINGER_UPPER_COLOR, "bollinger_lower_color": BOLLINGER_LOWER_COLOR,
        "simulated": True, "updated": datetime.now().isoformat(), "controls": CONTROLS_ENABLED,
        "paused": bool(PAUSED.get("paused", False)), "symbols": sorted(list(SYMBOL_MAP.keys())) if SYMBOL_MAP else [live_sym],
        "Z": int(getattr(st, "Z", 0)), "z": int(getattr(st, "Z", 0)),
        "O": _f_at(getattr(st, "O", []), idx) if hasattr(st, "O") else 0.0, "o": _f_at(getattr(st, "o", []), idx) if hasattr(st, "o") else 0.0,
        "W": _f_at(getattr(st, "W", []), idx) if hasattr(st, "W") else 0.0, "w": _f_at(getattr(st, "w", []), idx) if hasattr(st, "w") else 0.0,
        "I": _f_at(getattr(st, "I", []), idx) if hasattr(st, "I") else 0.0, "iI": _f_at(getattr(st, "iI", []), idx) if hasattr(st, "iI") else 0.0,
        "J": _f_at(getattr(st, "J", []), idx) if hasattr(st, "J") else 0.0, "iJ": _f_at(getattr(st, "iJ", []), idx) if hasattr(st, "iJ") else 0.0,
        "iZ": _f_at(getattr(st, "iZ", []), idx) if hasattr(st, "iZ") else 0.0, "iz": _f_at(getattr(st, "iZ", []), idx) if hasattr(st, "iZ") else 0.0,
        "iW": _f_at(getattr(st, "iW", []), idx) if hasattr(st, "iW") else 0.0, "iw": _f_at(getattr(st, "iW", []), idx) if hasattr(st, "iW") else 0.0,
        "iO": _f_at(getattr(st, "iO", []), idx) if hasattr(st, "iO") else 0.0, "io": _f_at(getattr(st, "iO", []), idx) if hasattr(st, "iO") else 0.0,
        "tick_tock": int(getattr(st, "tick", 0)), "signature": str(getattr(st, "signature", "")),
        "safety": bool(sig.get("safety", getattr(st, "safety", False))), "KC": bool(sig.get("KC", getattr(st, "KC", False))),
        "invert": bool(sig.get("invert", getattr(st, "invert", False))), "tag": int(sig.get("tag", getattr(st, "tag", -1))),
        "prime": int(sig.get("prime", getattr(st, "prime", -1))), "dime": int(sig.get("dime", getattr(st, "dime", -1))), "mem": int(sig.get("mem", getattr(st, "mem", -1))),
        "trailing_stop_active": bool(sig.get("trailing_stop_active", getattr(st, "trailing_stop_active", False))),
        "trailing_stop_price": str(sig.get("trailing_stop_price", getattr(st, "trailing_stop_price", ""))),
        "trailing_take_profit": str(sig.get("trailing_take_profit", getattr(st, "trailing_take_profit", ""))),
        "trailing_stop_entry": str(sig.get("trailing_stop_entry", getattr(st, "trailing_stop_entry", ""))),
        "trailing_stop_side": str(sig.get("trailing_stop_side", getattr(st, "trailing_stop_side", ""))),
        "has_open_long": bool(sig.get("has_open_long", getattr(st, "has_open_long", False))),
        "has_open_short": bool(sig.get("has_open_short", getattr(st, "has_open_short", False))),
        "lOrder_id": int(sig.get("lOrder_id", getattr(st, "lOrder_id", 0))), "kOrder_id": int(sig.get("kOrder_id", getattr(st, "kOrder_id", 0))),
        "last_kronecker_bar": int(sig.get("last_kronecker_bar", 0)),
        "market_m": int(sig.get("m_count", 0)), "market_n": int(sig.get("n_count", 0)),
        "market_imbalance": int(sig.get("market_imbalance", int(sig.get("m_count", 0)) - int(sig.get("n_count", 0)) - 2)), "market_regime": str(sig.get("market_regime") or ("BULLISH" if (int(sig.get("m_count", 0)) - int(sig.get("n_count", 0)) - 2) > 2 else ("BEARISH" if (int(sig.get("m_count", 0)) - int(sig.get("n_count", 0)) - 2) < -2 else "NEUTRAL"))),
        "last_volume": str(getattr(st, "last_volume", "")), "last_inbound_message_id": getattr(st, "last_inbound_message_id", ""),
        "signal_tick": getattr(st, "signal_tick", None), "engine_initialized": bool(sig.get("engine_initialized", getattr(st, "FG", False))),
        }

def _clear_engine_fvg_anchors():
    """Remove every engine FVG anchor: BL / BL_type cleared, FVG reset to
    -1 (its empty value) and bL reset to the empty placeholder. Mirrors
    what main.py _maintain_fvg_lines() does per popped anchor (BL.pop +
    BL_type.pop + FVG -= 1), applied to the whole list."""
    try:
        if ENGINE is None:
            return
        st = ENGINE.state
        st.BL.clear()
        st.BL_type.clear()
        st.FVG = -1
        st.bL = "   "
    except Exception:
        pass


def _do_control(action, params):
    action = str(action or "").strip()
    if action == "fvg_add":
        try:
            price = str(params.get("price", "")).strip(); typ = str(params.get("type", "top")).strip().lower()
            if not price:
                return {"error": "price_required", "simulated": True}
            # POST-AUDIT FIX: a non-numeric price must not be stored - it
            # can never render (parseFloat -> NaN) and pollutes /fvg.
            try:
                Decimal(price)
            except Exception:
                return {"error": "invalid_price", "detail": f"price must be numeric, got: {price}", "simulated": True}
            # POST-AUDIT FIX: normalise "bottom" -> "bott", the only
            # bottom type _Bott() / the chart ever produce or match.
            typ = "bott" if typ in ("bott", "bottom") else "top"
            MANUAL_FVG.append({"price": price, "type": typ, "source": "manual", "idx": len(MANUAL_FVG)})
            return {"ok": True, "fvg": _fvg_list(), "fvgs": _fvg_list(), "simulated": True}
        except Exception as e: return {"error": str(e), "simulated": True}
    if action == "fvg_clear":
        # POST-AUDIT FIX: clear BOTH lists. The old code cleared the
        # manual list only, so DELETE /fvg and POST /fvg clear left
        # every engine anchor in place while claiming to clear all.
        MANUAL_FVG.clear(); _clear_engine_fvg_anchors(); return {"ok": True, "fvg": _fvg_list(), "fvgs": _fvg_list(), "simulated": True}
    m = _main_module()
    if m is not None and hasattr(m, "_execute_control"):
        try: return m._execute_control(action, params, source="dashboard", engine=ENGINE)
        except Exception as e: return {"error": str(e), "simulated": True}
    return {"error": "engine not started", "simulated": True}

HTML = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>AE TWA &mdash; Seedling x AEEA (SIMULATED)</title>
<style>

:root{--bg:#0A1024;--card:#121B36;--card2:#1E2A4A;--line:#1E2A4A;--text:#eef1ff;--muted:#9aa6d6;--green:#34D399;--cyan:#5CE1E6;--teal:#2DD4BF;--pink:#ff8fc7;--gold:#FBBF24;--red:#F87171;--btn:#2b3a6e;--btn2:#3b2f6e}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font-family:system-ui,-apple-system,Segoe UI,Roboto,Arial,sans-serif;line-height:1.45;padding:0}
a{color:var(--cyan)}.wrap{max-width:880px;margin:0 auto;padding:16px 14px 40px}
header{display:flex;justify-content:space-between;align-items:flex-start;gap:12px}h1{font-size:26px;margin:4px 0 2px}.sub{color:var(--muted);font-size:13px;margin:0}
.badge{display:inline-flex;gap:6px;align-items:center;border:1px solid var(--line);border-radius:999px;padding:6px 10px;font-size:12px;white-space:nowrap;background:#121B36}
.badge.warn{background:#2a230a;color:var(--gold)}.dot{width:9px;height:9px;border-radius:50%;background:#888}.dot.ok{background:var(--green)}.dot.wait{background:var(--gold)}.dot.err{background:var(--red)}
.card{background:var(--card);border:1px solid var(--line);border-radius:18px;padding:16px;margin-top:14px}
.card h2{margin:0;font-size:18px}.card h3{margin:14px 0 6px;font-size:15px}
.pet{display:flex;gap:16px;align-items:center}.avatar{font-size:72px;line-height:1}.bubble{flex:1;background:var(--card2);border:1px solid var(--line);border-radius:14px;padding:10px 12px;font-size:14px}
.mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace}.small{font-size:12px;color:var(--muted)}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;margin-top:12px}
.grid .card{margin-top:0;border-radius:12px;padding:10px}.grid .card .k{color:var(--muted);font-size:11px;text-transform:uppercase}.grid .card .v{font-size:20px;margin-top:2px}
@media(max-width:520px){.grid{grid-template-columns:1fr 1fr}.pet{flex-direction:column;align-items:flex-start}.avatar{font-size:64px}}
.bar{height:8px;background:#0A1024;border-radius:999px;overflow:hidden;border:1px solid var(--line)}.fill{height:100%;background:linear-gradient(90deg,var(--cyan),var(--green));border-radius:999px}
.fill.hunger{background:linear-gradient(90deg,#ffb86b,#F87171)}.fill.energy{background:linear-gradient(90deg,#ffe066,#34D399)}
.row{display:flex;justify-content:space-between;font-size:12px;color:var(--muted);margin:2px 0 4px}.row b{color:var(--text)}
.btns,.toolbar{display:flex;flex-wrap:wrap;gap:8px;margin-top:12px}
button{border:0;border-radius:12px;padding:11px 14px;font-size:14px;font-weight:600;cursor:pointer;color:#fff;background:var(--btn)}
button.primary{background:#1f7a4d}button.warn,button.danger{background:#7a2f2f}button:disabled{opacity:.55;cursor:not-allowed}
button.active{background:#1f7a4d}button.bb-on{background:#00331a;color:#00ff88;border:1px solid #00ff88}button.arc-on{background:#2a1440;color:#cc88ff;border:1px solid #aa66ff}button.vol-on{background:var(--btn)}
input,select{width:100%;padding:11px 12px;border-radius:12px;border:1px solid var(--line);background:#0A1024;color:var(--text);font-size:14px}input:disabled,select:disabled{opacity:.6}
.two{display:grid;grid-template-columns:1fr auto;gap:8px;margin-top:8px}@media(max-width:520px){.two{grid-template-columns:1fr}}
.kv{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:10px}@media(max-width:520px){.kv{grid-template-columns:1fr}}
.kv div{background:#121B36;border:1px solid var(--line);border-radius:12px;padding:9px 10px;font-size:13px}.kv b{display:block;font-size:11px;letter-spacing:.04em;text-transform:uppercase;color:var(--muted);margin-bottom:2px}
.log{max-height:220px;overflow:auto;margin:10px 0 0;padding-left:18px;font-size:13px}.log li{margin:6px 0}
.chips{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}.chip{background:#0A1024;border:1px solid var(--line);border-radius:999px;padding:4px 9px;font-size:12px}
.codex-canvas,.chart-canvas{width:100%;height:auto;display:block;background:#050510;border:1px solid var(--line);border-radius:14px;margin-top:10px}
canvas#chartCanvas{height:320px}
.reply{background:#121B36;border:1px solid var(--line);border-radius:12px;padding:10px 12px;margin-top:8px;font-size:13px}.reply b{color:var(--cyan)}
.strip{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}.pill{background:#121B36;border:1px solid var(--line);border-radius:999px;padding:6px 10px;font-size:12px}.pill b{color:var(--text)}
.tbl{width:100%;border-collapse:collapse;margin-top:10px;font-size:13px}.tbl th,.tbl td{border:1px solid var(--line);padding:8px;text-align:left;vertical-align:top}.tbl th{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.04em}
.waitbox{background:#2a230a;border:1px solid #7a6a1f;border-radius:12px;padding:10px 12px;margin-top:12px;font-size:13px}
.buy{color:var(--green);font-weight:700}.sell{color:#F87171;font-weight:700}.neut{color:var(--muted)}
.panel{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:12px;margin-top:12px}
.flex{display:flex;flex-wrap:wrap;gap:10px}.flex>*{flex:1 1 280px}
.modal{position:fixed;inset:0;background:rgba(0,0,0,.7);display:none;align-items:center;justify-content:center;z-index:99}
.modal.open{display:flex}.modalBox{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:14px;max-width:520px;width:92%;max-height:88vh;overflow:auto}
.row2{display:flex;gap:8px;align-items:center;margin:6px 0;flex-wrap:wrap}.row2 label{min-width:90px;color:var(--muted);font-size:13px}
.symItem{padding:8px;border-bottom:1px solid var(--line);cursor:pointer}.symItem:hover{background:var(--card2)}
.toast{border:1px solid var(--line);border-radius:8px;padding:8px;margin:4px 0;font-size:12px;background:var(--card)}
.bb-title,.arc-title{font-weight:bold;cursor:pointer;font-size:13px}.bb-body,.arc-body{font-size:12px;color:var(--text);margin-top:4px}
.bb-swatch{display:inline-block;width:12px;height:3px;background:#00ff88;vertical-align:middle}.bb-swatch.lower{background:#fff}
.arc-swatch{display:inline-block;width:12px;height:0;border-top:2px dashed #aa66ff;vertical-align:middle}.hidden{display:none}
table{width:100%;border-collapse:collapse;font-size:13px;margin-top:8px}td,th{border-bottom:1px solid var(--line);padding:6px 8px;text-align:left}th{color:var(--muted)}
#toastStack{position:fixed;right:12px;bottom:12px;z-index:9999;display:flex;flex-direction:column;gap:8px;max-width:280px;pointer-events:none}
#toastStack .toast{pointer-events:auto;border-left:4px solid #9aa6d6;box-shadow:0 6px 24px rgba(0,0,0,.45);cursor:pointer}
#chartCanvas{touch-action:none;cursor:grab;user-select:none;-webkit-user-select:none;-webkit-touch-callout:none}
#chartCanvas.panning{cursor:grabbing}#chartCanvas.pan-armed{outline:2px solid #aa66ff;outline-offset:-2px}#panHint.panning{color:#cc88ff}
.notfixed{border:1px dashed #7a6a1f;border-radius:12px;padding:10px 12px;margin-top:10px;font-size:13px;color:var(--muted)}
.notfixed b{color:var(--gold)}

</style>

<body><div id="toastStack"></div><div class="wrap">
<header><div><h1>AE TWA &mdash; Seedling x AEEA</h1><p class="sub">Fusion AEI + AEEA. Backend is authoritative when connected. Frontend only renders backend state. WAITING means WAITING: no bars, no price, no indicators, no seed values until the backend delivers real ones.</p></div><span class="badge" id="connBadge"><span class="dot wait" id="dot"></span><span>SIMULATED &middot; NO BROKER</span></span></header>

<div class="card" id="feedStrip"><h2>Ordered market feed &mdash; one ordered stream, consumed once</h2><p class="small" style="margin:6px 0 0">Backend owns the ordered stream. This page re-reads <span class="mono">GET /api/state</span> every 5 seconds. It never computes truth locally.</p>
<div class="strip"><span class="pill">ordered_index <b id="mOrdered">&mdash;</b></span><span class="pill">symbol <b id="mSymbol">&mdash;</b></span><span class="pill">price <b id="mPrice">&mdash;</b></span><span class="pill">provider <b id="mProvider">&mdash;</b></span><span class="pill">source <b id="mSource">WAITING</b></span></div>
<div style="margin-top:10px"><label class="small" for="symSearch">Symbol picker &mdash; search, then pick. Picking posts a symbol change to the backend.</label><input id="symSearch" placeholder="Search symbol - e.g. BTC, ES, AAPL, EUR" oninput="renderSymbols()"></div>
<div id="symList"></div>
<p class="small" style="margin-top:8px">Auto-poll ON = this page re-reads state every 5 seconds. Symbol below is backend-configured. <button onclick="openSymbol()">Symbol: <span id="symLabel">BTC-USD</span> &#9662;</button></p>
<div class="waitbox" id="feedWait">WAITING &mdash; no real feed yet. Nothing below is market data until the backend delivers it.</div></div>

<div class="card"><div class="pet"><div class="avatar" id="avatar">&#127793;</div><div style="flex:1;min-width:0"><div class="bubble" id="speech">Hello. I am your Seedling. Connect the backend, then feed me a prime.</div><div class="small" style="margin-top:8px"><span id="stageLabel">Stage: Seedling</span> &nbsp; <span id="petGen">Generation: WAITING</span></div>
<div class="grid"><div><div class="row"><span>Hunger (companion UI)</span><b id="hungerVal">WAITING</b></div><div class="bar"><div class="fill hunger" id="hungerBar" style="width:0%"></div></div></div><div><div class="row"><span>Energy (companion UI)</span><b id="energyVal">WAITING</b></div><div class="bar"><div class="fill energy" id="energyBar" style="width:0%"></div></div></div><div><div class="row"><span>Bond (companion UI)</span><b id="bondVal">WAITING</b></div><div class="bar"><div class="fill" id="bondBar" style="width:0%"></div></div></div><div><div class="row"><span>XP (companion UI)</span><b id="xpVal">WAITING</b></div><div class="bar"><div class="fill" id="xpBar" style="width:0%"></div></div></div></div>
<p class="small" style="margin-top:8px">Hunger / Energy / Bond have no backend source, so they stay WAITING. They are not seed truth and nothing here changes them.</p>
<div class="btns"><button class="primary" disabled title="Not in Fixed B: no /step endpoint">Feed a Prime &middot; Step</button><button disabled title="Not in Fixed B">Play Hopf</button><button disabled title="Not in Fixed B">Rest</button><button disabled title="Not in Fixed B">Talk</button><button class="warn" onclick="ctl('reset')">Reset</button></div>
<div class="two"><input id="teachInput" placeholder="Teach a word &mdash; not in Fixed B" disabled><button id="teachBtn" disabled>Teach</button></div>
<div class="two"><input id="talkInput" placeholder="Say something &mdash; not in Fixed B" disabled><button id="sayBtn" disabled>Say</button></div>
<canvas id="codexCanvas" class="codex-canvas" width="820" height="220"></canvas><p class="small" id="codexNote">Codex canvas draws only backend seed values. Seed / lattice / s2 / r2 are not in Fixed B, so this canvas stays WAITING &mdash; no synthetic drawing.</p></div></div></div>

<div class="card"><h2>Sound &mdash; backend acoustization</h2><p class="small" style="margin:6px 0 0">Sound is acoustization, not music. In the Fusion TWA the backend computes it from seed deviation. Acoustization is not in Fixed B, so this card stays WAITING &mdash; nothing is synthesised here.</p>
<div class="btns"><button disabled>Sound ON</button><button disabled>Sound OFF</button><button disabled>Play Self As Sound</button><button disabled>Continuous Sound: OFF</button></div><p class="small" id="sndState" style="margin-top:8px">WAITING &mdash; no acoustization object from backend (not in Fixed B).</p></div>

<div class="card"><h2>Live Seed &mdash; AEI &middot; exact Fractions from backend</h2><p class="small" id="liveNote" style="margin:6px 0 0">WAITING &mdash; seed loop is not in Fixed B. No seed values are shown, and none are invented.</p>
<div class="kv"><div><b>State</b><span id="lv-state">&mdash;</span></div><div><b>Tick</b><span id="lv-tick">&mdash;</span></div><div><b>Generation (backend)</b><span id="lv-gen">WAITING</span></div><div><b>Prime count</b><span id="lv-prime-count">WAITING</span></div><div><b>Lattice &middot; points (list, WAITING = empty)</b><span id="lv-lattice">WAITING</span></div><div><b>Primes</b><span id="lv-primes">WAITING</span></div><div><b>s2</b><span id="lv-s2">WAITING</span></div><div><b>r2</b><span id="lv-r2">WAITING</span></div><div><b>Deviation</b><span id="lv-dev">WAITING</span></div><div><b>Coherence</b><span id="lv-coh">WAITING</span></div><div><b>I</b><span id="lv-i">WAITING</span></div><div><b>I gate (2/3)</b><span id="lv-i-gate">WAITING</span></div></div>
<div class="notfixed"><b>Not in Fixed B.</b> Crawler, symbolic, fibration, observer, evolution and DbZ fields are AEI seed-loop fields. This single-repo build serves the AEEA market engine only, so they stay WAITING instead of showing invented values. Enqueue-crawler and CS-feedback controls are therefore disabled &mdash; those endpoints do not exist in Fixed B.</div>
<div class="two" style="margin-top:10px"><input id="crawlerUrl" placeholder="Crawler URL to enqueue &mdash; not in Fixed B" disabled><button id="crawlerEnqueueBtn" disabled>Enqueue crawler URL</button></div>
<div class="two" style="margin-top:10px"><input id="csFeedbackNote" placeholder="CS feedback note &mdash; not in Fixed B" disabled><button id="csFeedbackBtn" disabled>Send CS feedback</button></div></div>

<div class="card"><h2>Lingoso &mdash; A &middot; U &middot; M &middot; AUM &middot; arc-length language</h2><p class="small" style="margin:6px 0 0">A = outward spiral, U = chord, M = closed loop, AUM = the three in order. Lingoso encoding is not in Fixed B, so these buttons are disabled &mdash; no <span class="mono">/encode-syllable</span> call is made.</p>
<div class="btns"><button id="lingA" disabled>A &middot; spiral</button><button id="lingU" disabled>U &middot; chord</button><button id="lingM" disabled>M &middot; loop</button><button id="lingAUM" disabled>AUM &middot; full arc</button></div><p class="small" id="lingLast" style="margin-top:8px">Last: WAITING &mdash; not in Fixed B.</p></div>

<div class="card"><h2>AEEA Market &mdash; chart &middot; BB &middot; delta &middot; regime &middot; P_arc &middot; FVG &middot; orders</h2><p class="small" style="margin:6px 0 0">This is the live Fixed B section. Everything here comes from <span class="mono">GET /api/state</span>. Execution is SIMULATED: instant fill at last price, no broker, no real fill.</p>
<div class="toolbar">
<button onclick="openTF()">TF: <span id="tfLabel">1m</span> &#9662;</button>
<button id="btnChartType" onclick="toggleChartType()">CANDLES</button>
<button id="btnViewChart" onclick="setView('chart')" class="active">CHART</button>
<button id="btnViewGrid" onclick="setView('grid')">GRID</button>
<button id="btnViewRegime" onclick="setView('regime')">REGIME</button>
<button onclick="openIndicator()">+ IND</button>
<button onclick="toggleFvgPanel()">&#8497;_VG list</button>
<button id="btnBB" onclick="toggleBB()" class="bb-on" title="Bollinger family: 58 periods, 3-60. Upper = green, lower = white.">BBx58</button>
<button id="btnVol" onclick="toggleVol()" class="vol-on active">VOL</button>
<button id="btnArc" onclick="toggleArc()" class="arc-on active">ARC</button>
<button onclick="ctl('projection')">Refresh projection</button>
<button onclick="openSettings()">Settings</button>
<button onclick="openHelp()">Help</button>
</div>
<div class="toolbar">
<button onclick="scrollToFirst()">|&lt; First</button>
<button onclick="scrollBack()">&#9664; Back</button>
<button onclick="scrollForward()">Forward &#9654;</button>
<button onclick="showArcPath()" class="arc-on">Show ARC &#9654;</button>
<button onclick="scrollToLive()">Live</button>
<button onclick="resetView()">Reset view</button>
<button onclick="zoomIn()">Zoom +</button>
<button onclick="zoomOut()">Zoom -</button>
<span class="small" id="offsetLabel">view: live</span>
<span class="small">Full range: First bar to projection endpoint. Long-press + drag also pans. Seam = real / projected boundary.</span>
</div>
<div id="bbLegend" class="panel"><div class="bb-title" id="bbLegendTitle">BBx58 <span id="bbLegendToggle">[+]</span></div><div class="bb-body" id="bbLegendBody"><div><span class="bb-swatch"></span> Upper (green, p3 to p60)</div><div><span class="bb-swatch lower"></span> Lower (white, p3 to p60)</div><div>Period 3 = faintest &middot; Period 60 = strongest</div><div>Population sd, dev=2, close, shift=0</div><div style="opacity:.7">BigInt accumulators are exact; final Math.sqrt is float64.</div></div></div>
<div id="arcLegend" class="panel"><div class="arc-title" id="arcLegendTitle">ARC Projection <span id="arcLegendToggle">[+]</span></div><div class="arc-body" id="arcLegendBody"><div><span class="arc-swatch"></span> Projected path (dashed, ahead of last bar)</div><div>Branch: <span id="arc-branch">-</span></div><div>Horizon: <span id="arc-horizon">-</span> bars</div><div>Provider: <span id="arc-provider">-</span></div><div>Trigger: <span id="arc-trigger">-</span></div><div>Scroll forward past last bar to reach projected TP.</div></div></div>
<div class="grid" id="cards"></div>
<div id="viewChart">
<div style="display:flex;justify-content:space-between"><b id="chartHeader">Chart</b><span id="crosshairReadout" class="small">Hover chart for OHLC + crosshair</span></div>
<canvas id="chartCanvas" width="900" height="320"></canvas>
<div class="small" id="panHint">Long-press + drag on the chart to move it &middot; Drag left to see projection / TP &middot; Drag right to go back to first bar &middot; Tap / hover still shows crosshair &middot; Zoom + / - changes how many bars fit</div>
<div class="small">Blue = bullish candle &middot; Red = bearish candle &middot; Dashed purple = arc-length projection &middot; Blue horizontal = FVG top &middot; Red horizontal = FVG bott &middot; Green = Bollinger upper (58 periods, 3-60) &middot; White = Bollinger lower (58 periods, 3-60)</div>
<div id="subPanelStack"></div>
</div>
<div id="viewGrid" style="display:none"><h3>OHLCV grid</h3><table><thead><tr><th>Time</th><th>Open</th><th>High</th><th>Low</th><th>Close</th><th>Volume</th></tr></thead><tbody id="gridBody"></tbody></table></div>
<div id="viewRegime" style="display:none"><h3>Regime map</h3><table><thead><tr><th>Idx</th><th>Regime</th><th>k</th><th>l</th><th>Premium</th><th>Discount</th><th>HH</th><th>LL</th></tr></thead><tbody id="regimeBody"></tbody></table></div>
<div class="flex">
<div class="panel"><h3>Order ticket - SIMULATED</h3>
<div class="row2"><label>Side</label><select id="otSide"><option>BUY</option><option>SELL</option></select></div>
<div class="row2"><label>Lot</label><input id="otLot" value="0.01"></div>
<div class="row2"><label>SL</label><input id="otSL" value="0"></div>
<div class="row2"><label>TP</label><input id="otTP" value="0"></div>
<div class="row2"><button class="primary" onclick="placeOrder()">PLACE simulated order</button><button class="danger" onclick="ctl('close',{ticket:'all'})">CLOSE ALL</button></div>
<div id="orderResult" class="small"></div>
<h4>Open simulated orders</h4><table><thead><tr><th>Ticket</th><th>Side</th><th>Entry</th><th>SL</th><th>TP</th><th>Lot</th><th>PnL</th><th></th></tr></thead><tbody id="ordersBody"></tbody></table>
</div>
<div class="panel"><h3>Projection</h3><div id="projMeta"></div><h3>FVG list</h3><div id="fvgList"></div>
<div class="row2"><input id="fvgPrice" placeholder="price"><select id="fvgType"><option value="top">top (blue)</option><option value="bott">bott (red)</option></select><button onclick="addFvg()">Add manual FVG</button><button onclick="ctl('fvg_clear',{})">Clear manual</button></div>
<div class="small">Engine FVG lines are engine-generated. Manual lines are display-only overlays.</div>
</div>
</div>
<div class="panel"><h3>Engine</h3><div id="enginePanel"></div><h3>Bot relay log</h3><div id="botLog"></div><h3>Recent signals / executions / toasts</h3><p class="small">Latest toasts float bottom-right (Fusion toast stack). Full bot log is above.</p></div>
<div class="panel"><h3>Controls</h3>
<div class="row2"><label>Control token</label><input id="token" type="password" placeholder="DASHBOARD_TOKEN"><span class="small">Required when controls are enabled.</span></div>
<div class="row2"><label>Symbol</label><select id="symSelect"></select><input id="symCustom" placeholder="or type e.g. SOL-USD"><button onclick="changeSymbol()">Switch symbol</button></div>
<div class="row2"><button onclick="ctl('pause')">Pause feed</button><button onclick="ctl('resume')">Resume feed</button><button onclick="ctl('start_feed')">Seed 200-bar history</button><button onclick="ctl('projection')">Refresh projection</button><button onclick="ctl('test_push')">Send test push</button><button onclick="ctl('status')">Status</button><button onclick="ctl('settings')">Settings</button></div>
<div id="ctlResult" class="small"></div></div>
</div>

<div class="card"><h2>Backend replies &mdash; what the backend said back</h2><p class="small" style="margin:6px 0 0">Last control / order reply, in full. No local-only paths: every write goes through <span class="mono">POST /api/control</span> to the same handler the Telegram bot uses.</p><div class="reply" id="replies"><b>Backend replies</b><div id="ctlResult2" class="small">No control call yet.</div></div></div>

<div class="card"><h2>Loop log + AEEA log</h2><p class="small" style="margin:6px 0 0">Bot relay log from <span class="mono">GET /api/state</span> (<span class="mono">bot_log</span>). Toasts float bottom-right.</p><div id="log"><div class="small">See Bot relay log in the AEEA Market card above.</div></div></div>

</div>
<div id="modalSymbol" class="modal"><div class="modalBox"><h3>Symbol picker</h3><input id="symSearch2" placeholder="Search symbol..."><div id="symList2"></div><button onclick="closeModal('modalSymbol')">Close</button></div></div>
<div id="modalTF" class="modal"><div class="modalBox"><h3>Timeframe</h3><div id="tfList"></div><button onclick="closeModal('modalTF')">Close</button></div></div>
<div id="modalInd" class="modal"><div class="modalBox"><h3>Add indicator subpanel</h3><div id="indList"></div><button onclick="closeModal('modalInd')">Close</button></div></div>
<div id="modalSettings" class="modal"><div class="modalBox"><h3>Settings - SIMULATED</h3><div id="settingsForm"></div><div class="row2"><button class="primary" onclick="saveSettings()">Save</button><button onclick="closeModal('modalSettings')">Cancel</button></div></div></div>
<div id="modalHelp" class="modal"><div class="modalBox"><h3>Help - bot commands (all SIMULATED)</h3><pre>/help  /start
/status
/regime
/signal
/indicators
/fvg
/chart
/projection
/diagnostics
/reset
/start_feed
/stop_feed
/symbol SYM            e.g. /symbol ETH-USD
/pause
/resume
/orders
/order BUY|SELL [lot] [sl] [tp]   e.g. /order BUY 0.01 90 110
/close &lt;ticket|all&gt;
/settings
/test_push
/info
/probe
/webapp
/whoami
JSON relay: {"action":"symbol","symbol":"ETH-USD"}
JSON relay: {"action":"order","side":"BUY","lot":"0.01","sl":"90","tp":"110"}
Only the bound chat (TELEGRAM_CHAT_ID) is answered.
BBx58: 58 periods 3-60, BigInt, graded alpha 0.06-0.28. ARC: forward bars, seam marker, computed_at gated.
Fusion cards above the AEEA card (Seedling / Sound / Live Seed / Lingoso) are AEI-side and are NOT in Fixed B &mdash; they stay WAITING, nothing is synthesised.
</pre><button onclick="closeModal('modalHelp')">Close</button></div></div>
<script>

let S=null, TF=1, chartType='CANDLES', view='chart', showBB=true, showVol=true, showArc=true, subPanels=[];
let cross={x:null,y:null}; let _aggCache=null, _famCache=null;
let offsetBars=0;
let visibleBars=80;
let _autoScrolledToProjection=false, _lastAutoScrollSymbol='';
let _pan={active:false,armed:false,timer:null,startX:0,startY:0,startOffset:0,pointerId:null,moved:false};
const PAN_LONG_PRESS_MS=350, PAN_MOVE_CANCEL_PX=10;
let _bbCache=null, _bbCacheBarsRef=null, _bbCacheLastTs='', _bbCacheLastClose=NaN;
let _heldProjection=null, _heldProjectionComputedAt='';
const BB_MIN_PERIOD=3, BB_MAX_PERIOD=60, BB_SCALE=1000000000000n;
function esc(s){return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;')}
const API_BASE=(()=>{const m=location.pathname.match(/^\/proxy\/\d+/); if(m) return m[0]+'/'; return (location.pathname.replace(/\/[^\/]*$/, '/')||'/')})();
async function api(path,opts){const url=path.startsWith('/')?API_BASE+path.replace(/^\//,''):API_BASE+path; const r=await fetch(url,opts); const t=await r.text(); let j={}; try{j=t?JSON.parse(t):{}}catch(e){j={__parse_error:t.slice(0,200)}}; if(!r.ok) throw new Error('HTTP '+r.status+' '+(j.error||'')); return j}
function token(){return document.getElementById('token').value}
function setConn(txt,cls){const b=document.getElementById('connBadge'); b.textContent=txt; b.className='badge '+(cls||'')}
function closeModal(id){document.getElementById(id).classList.remove('open')}
function openHelp(){document.getElementById('modalHelp').classList.add('open')}
function openSymbol(){var e=document.getElementById('feedStrip'); if(e) e.scrollIntoView({behavior:'smooth'}); var s=document.getElementById('symSearch'); if(s) s.focus(); renderSymbols()}
function renderSymbols(){if(!S) return; const q=(document.getElementById('symSearch').value||'').toUpperCase(); const list=(S.symbols||[]).filter(s=>s.includes(q)).slice(0,200); document.getElementById('symList').innerHTML=list.map(s=>'<div class=symItem onclick="pickSymbol(\\''+s+'\\')">'+s+'</div>').join('')||'<div class=small>No symbols</div>'}
function pickSymbol(s){closeModal('modalSymbol'); ctl('symbol',{symbol:s})}
function changeSymbol(){const v=(document.getElementById('symCustom').value||document.getElementById('symSelect').value||'').trim().toUpperCase(); if(!v) return; ctl('symbol',{symbol:v})}
function openTF(){document.getElementById('modalTF').classList.add('open'); const tfs=[['1m',1],['5m',5],['15m',15],['1h',60],['4h',240],['1d',1440]]; document.getElementById('tfList').innerHTML=tfs.map(t=>'<button onclick="setTF('+t[1]+',\\''+t[0]+'\\')">'+t[0]+'</button>').join(' ')}
function setTF(m,label){TF=m; document.getElementById('tfLabel').textContent=label; closeModal('modalTF'); render()}
function toggleChartType(){chartType=chartType==='CANDLES'?'LINE':'CANDLES'; document.getElementById('btnChartType').textContent=chartType; render()}
function setView(v){view=v; document.getElementById('viewChart').style.display=v==='chart'?'block':'none'; document.getElementById('viewGrid').style.display=v==='grid'?'block':'none'; document.getElementById('viewRegime').style.display=v==='regime'?'block':'none'; ['btnViewChart','btnViewGrid','btnViewRegime'].forEach(id=>document.getElementById(id).classList.remove('active')); document.getElementById(v==='chart'?'btnViewChart':v==='grid'?'btnViewGrid':'btnViewRegime').classList.add('active')}
function openIndicator(){document.getElementById('modalInd').classList.add('open'); const names=['RSI','CCI','Stochastic','ADX','Momentum','MFI']; document.getElementById('indList').innerHTML=names.map(n=>'<button onclick="addInd(\\''+n+'\\')">'+n+'</button>').join(' ')}
function addInd(n){if(!subPanels.includes(n)) subPanels.push(n); closeModal('modalInd'); render()}
function toggleFvgPanel(){const el=document.getElementById('fvgList'); el.style.display=el.style.display==='none'?'block':'none'}
function syncBbToggleUi(){const b=document.getElementById('btnBB'); if(b) b.classList.toggle('bb-on',showBB); const lg=document.getElementById('bbLegend'); if(lg) lg.style.display=showBB?'block':'none'}
function syncArcToggleUi(){const b=document.getElementById('btnArc'); if(b) b.classList.toggle('arc-on',showArc); const lg=document.getElementById('arcLegend'); if(lg) lg.style.display=showArc?'block':'none'}
function toggleBB(){showBB=!showBB; invalidateBbCache(); syncBbToggleUi(); render()}
function toggleVol(){showVol=!showVol; document.getElementById('btnVol').classList.toggle('active',showVol); render()}
function toggleArc(){showArc=!showArc; clampOffsetBars(); syncArcToggleUi(); render()}
function _maxOffset(){const total=(_aggCache&&_aggCache.length)?_aggCache.length:(S&&S.ohlcv?S.ohlcv.length:0); const fwd=(showArc&&S&&S.projection&&S.projection.path)?S.projection.path.length:0; if(total>visibleBars) return total-visibleBars; return 0}
function _minOffset(){const fwd=(showArc&&S&&S.projection&&S.projection.path)?S.projection.path.length:0; return -fwd}
function clampOffsetBars(){const fwd=(showArc&&S&&S.projection&&S.projection.path)?S.projection.path.length:0; if(offsetBars<_minOffset()) offsetBars=_minOffset(); if(offsetBars>_maxOffset()) offsetBars=_maxOffset(); const total=(_aggCache&&_aggCache.length)?_aggCache.length:(S&&S.ohlcv?S.ohlcv.length:0); const rightEdge=total-offsetBars; const leftEdge=rightEdge-visibleBars; const el=document.getElementById('offsetLabel'); if(el) el.textContent='bars '+Math.max(0,Math.floor(leftEdge)+1)+'-'+Math.min(total,Math.floor(rightEdge))+' of '+total+' + fwd '+fwd+' | offset '+offsetBars+' | zoom '+visibleBars; const ab=document.getElementById('arc-branch'); if(ab&&S&&S.projection) ab.textContent=(S.projection.meta||{}).kind||'-'; const ah=document.getElementById('arc-horizon'); if(ah&&S&&S.projection) ah.textContent=(S.projection.meta||{}).horizon||((S.projection.path||[]).length); const ap=document.getElementById('arc-provider'); if(ap&&S) ap.textContent=(S.projection.meta||{}).provider||S.provider||'-'; const at=document.getElementById('arc-trigger'); if(at&&S&&S.projection) at.textContent=S.projection.trigger||'-'}
function scrollForward(){offsetBars-=10; clampOffsetBars(); render()}
function scrollBack(){offsetBars+=10; clampOffsetBars(); render()}
function scrollToFirst(){offsetBars=_maxOffset(); clampOffsetBars(); render()}
function scrollToLive(){offsetBars=0; clampOffsetBars(); render()}
function resetView(){offsetBars=0; _autoScrolledToProjection=false; clampOffsetBars(); render()}
function showArcPath(){const fwd=(showArc&&S&&S.projection&&S.projection.path)?S.projection.path.length:0; if(!fwd){render(); return} offsetBars=-fwd; _autoScrolledToProjection=true; clampOffsetBars(); render()}
function zoomIn(){visibleBars=Math.max(20,visibleBars-10); clampOffsetBars(); render()}
function zoomOut(){visibleBars=Math.min(200,visibleBars+10); clampOffsetBars(); render()}
function _panClearTimer(){if(_pan.timer){clearTimeout(_pan.timer); _pan.timer=null}}
function _panSetHint(){const h=document.getElementById('panHint'); if(!h) return; if(_pan.active) h.textContent='Panning - release to stay here \u00b7 Drag left = forward to TP, drag right = back to first bar'; else h.textContent='Long-press + drag on the chart to move it \u00b7 Drag left to see projection / TP \u00b7 Drag right to go back to first bar \u00b7 Tap / hover still shows crosshair \u00b7 Zoom + / - changes how many bars fit'; h.classList.toggle('panning',_pan.active)}
function _panStart(e){const cv=document.getElementById('chartCanvas'); if(_pan.pointerId!==null) return; _pan.pointerId=e.pointerId; _pan.startX=e.clientX; _pan.startY=e.clientY; _pan.startOffset=offsetBars; _pan.moved=false; _pan.armed=false; _pan.active=false; _panClearTimer(); _pan.timer=setTimeout(()=>{if(_pan.pointerId!==e.pointerId) return; _pan.armed=true; _autoScrolledToProjection=true; cv.classList.add('pan-armed'); try{cv.setPointerCapture(e.pointerId)}catch(_){}},PAN_LONG_PRESS_MS)}
function _panMove(e){if(_pan.pointerId!==e.pointerId) return; const dx=e.clientX-_pan.startX, dy=e.clientY-_pan.startY; if(!_pan.active){if(Math.abs(dx)>PAN_MOVE_CANCEL_PX||Math.abs(dy)>PAN_MOVE_CANCEL_PX){_panClearTimer(); _pan.pointerId=null; document.getElementById('chartCanvas').classList.remove('pan-armed'); return} if(!_pan.armed) return; _pan.active=true; document.getElementById('chartCanvas').classList.remove('pan-armed'); document.getElementById('chartCanvas').classList.add('panning'); _panSetHint()} if(e.cancelable) e.preventDefault(); const W=document.getElementById('chartCanvas').getBoundingClientRect().width||900; const barsPerPx=visibleBars/W; offsetBars=_pan.startOffset+dx*barsPerPx; clampOffsetBars(); render()}
function _panEnd(e){if(_pan.pointerId!==e.pointerId) return; _panClearTimer(); const wasActive=_pan.active; _pan.active=false; _pan.armed=false; _pan.pointerId=null; const cv=document.getElementById('chartCanvas'); cv.classList.remove('panning'); cv.classList.remove('pan-armed'); _panSetHint(); if(wasActive){try{cv.releasePointerCapture(e.pointerId)}catch(_){}}}
function ctl(action,params){params=params||{}; return api('api/control',{method:'POST',headers:{'Content-Type':'application/json','X-Dashboard-Token':token()},body:JSON.stringify(Object.assign({action:action,token:token()},params))}).then(r=>{document.getElementById('ctlResult').textContent='['+action+'] '+JSON.stringify(r).slice(0,800); var _cr2=document.getElementById('ctlResult2'); if(_cr2) _cr2.textContent='['+action+'] '+JSON.stringify(r).slice(0,800); fetchState(); return r}).catch(e=>{document.getElementById('ctlResult').textContent='Control error: '+e+' (controls off? set ENABLE_DASHBOARD_CONTROLS=1 + DASHBOARD_TOKEN)'})}
function placeOrder(){const p={side:document.getElementById('otSide').value,lot:document.getElementById('otLot').value,sl:document.getElementById('otSL').value,tp:document.getElementById('otTP').value}; api('api/control',{method:'POST',headers:{'Content-Type':'application/json','X-Dashboard-Token':token()},body:JSON.stringify(Object.assign({action:'order',token:token()},p))}).then(r=>{document.getElementById('orderResult').textContent='SIMULATED: '+JSON.stringify(r).slice(0,600); fetchState()}).catch(e=>{document.getElementById('orderResult').textContent='Order error: '+e})}
function addFvg(){const p={price:document.getElementById('fvgPrice').value,type:document.getElementById('fvgType').value}; ctl('fvg_add',p)}
function openSettings(){if(!S) return; document.getElementById('modalSettings').classList.add('open'); const st=S.settings||{}; const keys=['max','min','Cc','cC','Memory','safetyOffSwitch','StopLoss','TakeProfit','lot','slip','Commssion']; document.getElementById('settingsForm').innerHTML=keys.map(k=>'<div class=row><label>'+k+'</label><input id=set_'+k+' value="'+esc(st[k]==null?'':st[k])+'"></div>').join('')}
function saveSettings(){const keys=['max','min','Cc','cC','Memory','safetyOffSwitch','StopLoss','TakeProfit','lot','slip','Commssion']; const p={}; keys.forEach(k=>{let v=document.getElementById('set_'+k).value; if(v==='true') v=true; else if(v==='false') v=false; p[k]=v}); ctl('apply_settings',p).then(()=>closeModal('modalSettings'))}
function _aggTs(b){const raw=String(b&&b.timestamp!=null?b.timestamp:''); if(!raw) return NaN; return Date.parse(raw.replace(' ','T'))}function aggregate(bars,mins){if(mins<=1) return bars; const sorted=bars.slice().sort((a,b)=>{const ta=_aggTs(a),tb=_aggTs(b); if(isNaN(ta)&&isNaN(tb)) return 0; if(isNaN(ta)) return 1; if(isNaN(tb)) return -1; return ta-tb}); const out=[]; let cur=null, curKey=null; sorted.forEach((b,bi)=>{let key=null; const ts=_aggTs(b); if(!isNaN(ts)) key=Math.floor(ts/(mins*60000)); else key='idx:'+bi; if(cur===null||key!==curKey){if(cur) out.push(cur); cur={open:b.open,high:b.high,low:b.low,close:b.close,volume:b.volume,timestamp:b.timestamp}; curKey=key} else {cur.high=Math.max(cur.high,b.high); cur.low=Math.min(cur.low,b.low); cur.close=b.close; cur.volume+=b.volume}}); if(cur) out.push(cur); return out}
function bbToBigFixed(x){if(!isFinite(x)) return 0n; const s=Number(x).toFixed(12); const neg=s.startsWith('-'); const sAbs=neg?s.slice(1):s; const parts=sAbs.split('.'); const intPart=parts[0]||'0'; const fracPart=(parts[1]||'').padEnd(12,'0').slice(0,12); const combined=intPart+fracPart; let bi=0n; for(let i=0;i<combined.length;i++){bi=bi*10n+BigInt(combined.charCodeAt(i)-48)} return neg?-bi:bi}
function bbFromBigFixed(bi){return Number(bi)/1e12}
function invalidateBbCache(){_bbCache=null; _bbCacheBarsRef=null; _bbCacheLastTs=''; _bbCacheLastClose=NaN}
function computeBollingerFamily(bars){if(!bars||bars.length<BB_MAX_PERIOD+1) return null; const n=bars.length; const lastBar=bars[n-1]; if(_bbCache&&_bbCacheBarsRef===bars&&_bbCacheLastTs===(lastBar.timestamp||'')&&_bbCacheLastClose===lastBar.close) return _bbCache; const closesBig=new Array(n); for(let i=0;i<n;i++) closesBig[i]=bbToBigFixed(bars[i].close); const upper=[]; const lower=[]; const upperColors=[]; const lowerColors=[]; for(let p=BB_MIN_PERIOD;p<=BB_MAX_PERIOD;p++){const up=new Array(n).fill(NaN); const lo=new Array(n).fill(NaN); const pBig=BigInt(p); for(let i=p-1;i<n;i++){let sum=0n; for(let k=i-p+1;k<=i;k++) sum+=closesBig[k]; const meanBig=sum/pBig; let vsum=0n; for(let k=i-p+1;k<=i;k++){const d=closesBig[k]-meanBig; vsum+=d*d} const varianceBig=vsum/(pBig*BB_SCALE); const variance=bbFromBigFixed(varianceBig); const sd=Math.sqrt(variance); const mean=bbFromBigFixed(meanBig); up[i]=mean+2*sd; lo[i]=mean-2*sd} upper.push(up); lower.push(lo); const t=(p-BB_MIN_PERIOD)/(BB_MAX_PERIOD-BB_MIN_PERIOD); const a=0.06+(0.28-0.06)*t; upperColors.push('rgba(0,255,136,'+a.toFixed(3)+')'); lowerColors.push('rgba(255,255,255,'+a.toFixed(3)+')')} _bbCache={upper,lower,upperColors,lowerColors,periods:58}; _bbCacheBarsRef=bars; _bbCacheLastTs=lastBar.timestamp||''; _bbCacheLastClose=lastBar.close; return _bbCache}
function render(){if(!S) return; try{_renderBody()}catch(e){try{setConn('render: '+e,'warn')}catch(_){} console.warn('render body failed, still drawing chart',e)} try{drawChart()}catch(e){try{drawError(String(e))}catch(_){}} try{drawSubPanels()}catch(e){console.warn('subpanels failed',e)} return}function toastLabel(t){if(!t) return ''; if(t.kind==='close'){var cl=Array.isArray(t.closed)?t.closed.map(function(x){return '#'+x}).join(', '):''; return '✂️ Close '+(t.ticket!==-1&&t.ticket!==''&&t.ticket!=null?'#'+t.ticket:'all')+' — closed '+(cl||'—')+' @ '+t.price} if(t.kind==='execution'){return '⚡ '+(t.event||'EXEC')+' '+(t.side||'')+' '+(t.ticket!==-1&&t.ticket!==''&&t.ticket!=null?'#'+t.ticket:'')+' @ '+t.price} if(t.kind==='signal'){return '🎯 '+(t.type||'')+' @ '+t.price} if(t.kind==='fvg'){return '📐 FVG '+(t.action||'')+' '+(t.type||'')+' @ '+t.price+' idx '+(t.idx!==''&&t.idx!=null?t.idx:'')} if(t.kind==='alert'){return '🔔 '+(t.sub||'alert')+' @ '+t.price} return (t.kind||'toast')}
function _renderBody(){if(!S) return; document.getElementById('symLabel').textContent=S.symbol||'?'; try{var _fs=function(id,v){var e=document.getElementById(id); if(e) e.textContent=(v==null||v==='')?'—':String(v)}; _fs('mOrdered', S.tick); _fs('mSymbol', S.symbol); _fs('mPrice', S.price); _fs('mProvider', S.provider); _fs('mSource', (S.ohlcv&&S.ohlcv.length)?'backend':'WAITING'); var _fw=document.getElementById('feedWait'); if(_fw) _fw.style.display=(S.ohlcv&&S.ohlcv.length)?'none':'block'; var _d=document.getElementById('dot'); if(_d) _d.className='dot '+((S.ohlcv&&S.ohlcv.length)?'ok':'wait');}catch(_){} const cards=[['Symbol',S.symbol],['Price',S.price],['Regime',S.regime],['Tick',S.tick],['m / n',(S.m_count)+' / '+(S.n_count)+' @ h='+(S.h||'-')],['Signal',S.signal],['Provider',S.provider],['Bars',S.ohlcv_count!=null?S.ohlcv_count:S.bars],['Signals',S.signals],['Open simulated orders',(S.orders||[]).length],['Paused',S.paused?'YES':'no'],['Controls',S.controls?'on':'off']]; document.getElementById('cards').innerHTML=cards.map(c=>'<div class=card><div class=k>'+c[0]+'</div><div class=v>'+esc(c[1])+'</div></div>').join(''); const sel=document.getElementById('symSelect'); if(sel.options.length===0){sel.innerHTML=(S.symbols||[]).slice(0,200).map(s=>'<option>'+s+'</option>').join('')}; document.getElementById('chartHeader').textContent=(S.symbol||'')+'  |  Regime: '+(S.regime||'')+'  |  m/n: '+(S.m_count)+' / '+(S.n_count)+'  |  Signal: '+(S.signal||''); document.getElementById('gridBody').innerHTML=(S.ohlcv||[]).slice(-60).reverse().map(b=>'<tr><td>'+esc(b.timestamp)+'</td><td>'+b.open+'</td><td>'+b.high+'</td><td>'+b.low+'</td><td>'+b.close+'</td><td>'+b.volume+'</td></tr>').join(''); document.getElementById('regimeBody').innerHTML=(S.regime_map||[]).slice(-40).map(r=>'<tr><td>'+r.index+'</td><td>'+esc(r.regime)+'</td><td>'+(r.k?'Y':'')+'</td><td>'+(r.l?'Y':'')+'</td><td>'+r.premium+'</td><td>'+r.discount+'</td><td>'+r.hh+'</td><td>'+r.ll+'</td></tr>').join(''); document.getElementById('ordersBody').innerHTML=(S.orders||[]).map(o=>'<tr><td>#'+o.ticket+'</td><td>'+o.side+'</td><td>'+o.entry+'</td><td>'+o.sl+'</td><td>'+o.tp+'</td><td>'+o.lot+'</td><td>'+(o.pnl==null?'':o.pnl)+'</td><td><button onclick="ctl(\\'close\\',{ticket:'+o.ticket+'})">Close</button></td></tr>').join('')||'<tr><td colspan=8>No open simulated orders</td></tr>'; const proj=S.projection||{}; const meta=proj.meta||{}; const path=proj.path||[]; document.getElementById('projMeta').innerHTML='Kind: '+esc(meta.kind||'-')+'<br>Horizon: '+esc(meta.horizon||path.length)+'<br>Price now: '+esc(proj.current_price||S.price)+'<br>Signal: '+esc(proj.signal_level||'')+'<br>Path end: '+(path.length?esc(path[path.length-1].price):'-')+'<br>Trigger: '+esc(proj.trigger||'')+'<br>Computed: '+esc(proj.computed_at||''); document.getElementById('fvgList').innerHTML=(S.fvg||[]).map(f=>'<div>'+esc(f.type)+' @ '+esc(f.price)+' <span class=small>('+esc(f.source||'')+')</span></div>').join('')||'<div class=small>No FVG lines</div>'; const ss=S.signal_status||{}; document.getElementById('enginePanel').innerHTML='KC: '+ss.KC+' &middot; prime: '+ss.prime+' &middot; dime: '+ss.dime+' &middot; mem: '+ss.mem+' &middot; tag: '+ss.tag+' &middot; invert: '+ss.invert+' &middot; safety: '+ss.safety+'<br>on_track: '+ss.on_track_runs+' &middot; on_stand: '+ss.on_stand_runs+' &middot; trailing: '+(ss.trailing_stop_active?'active '+ss.trailing_stop_price:'-')+'<br>provider: '+esc(S.provider)+' &middot; updated: '+esc(S.updated); document.getElementById('botLog').innerHTML=(S.bot_log||[]).slice(-20).reverse().map(e=>'<div class=small>'+esc(e.ts)+' ['+esc(e.source)+'] '+esc(e.text)+' '+esc(e.result||'')+'</div>').join('')||'<div class=small>No bot relay activity yet. Send /help to the bot.</div>'; document.getElementById('toastStack').innerHTML=(S.recent||[]).slice(-5).reverse().map(t=>'<div class=toast><b>'+esc(toastLabel(t))+'</b><div class=small>'+esc(JSON.stringify(t))+'</div></div>').join('');}
function drawError(msg){const cv=document.getElementById('chartCanvas'); const ctx=cv.getContext('2d'); ctx.clearRect(0,0,cv.width,cv.height); ctx.fillStyle='#ff8888'; ctx.fillText('Server unreachable: '+msg,20,40); ctx.fillStyle='#aaccff'; ctx.fillText('Check terminal for Dashboard preview / OFF / FAILED, and DASHBOARD_PORT.',20,60)}
function drawChart(){const cv=document.getElementById('chartCanvas'); const ctx=cv.getContext('2d'); try{if(cv.clientWidth>0&&cv.width!==cv.clientWidth) cv.width=cv.clientWidth}catch(e){} ctx.clearRect(0,0,cv.width,cv.height); if(!S||!Array.isArray(S.ohlcv)){ctx.fillStyle='#aaccff'; ctx.fillText('No OHLCV in /api/state response - check /health and /api/state',20,40); return} let bars=aggregate(S.ohlcv||[],TF); _aggCache=bars; if(!bars.length){ctx.fillStyle='#aaccff'; ctx.fillText('Waiting for OHLCV... (server reachable, engine has 0 bars - feed/seed failed, see logs)',20,40); ctx.fillText('Provider: '+(S.provider||'-')+' | updated: '+(S.updated||'-')+' | symbol: '+(S.symbol||'-'),20,60); ctx.fillText('Check terminal for Startup history seed / feed errors, then wait 1 bar-close (1 min).',20,80); return} clampOffsetBars(); const projPath=(showArc&&S.projection&&Array.isArray(S.projection.path))?S.projection.path:[]; const forward=projPath.length; const totalSlots=bars.length+forward; const viewLen=Math.max(1,visibleBars); const rightEdge=bars.length-offsetBars; let windowStart=rightEdge-viewLen; const _visLeft=Math.max(0,Math.floor(windowStart)), _visRight=Math.min(bars.length,Math.ceil(windowStart+viewLen)); if(showArc&&!projPath.length){ctx.fillStyle='#cc88ff'; ctx.font='12px monospace'; ctx.textAlign='left'; const _pm=(S.projection&&S.projection.meta)||{}; ctx.fillText('ARC: no path - kind='+(S.projection&&S.projection.meta&&S.projection.meta.kind||'-')+' reason='+(_pm.reason||'-')+' trigger='+((S.projection&&S.projection.trigger)||'-')+' computed='+((S.projection&&S.projection.computed_at)||'-'),20,20); ctx.fillText('Wait for history replay, then press Refresh projection / Show ARC.',20,36)} const bb=showBB?computeBollingerFamily(bars):null; _famCache=bb; let prices=[]; for(let i=_visLeft;i<_visRight;i++){prices.push(bars[i].high,bars[i].low)} (S.fvg||[]).forEach(f=>prices.push(parseFloat(f.price))); (S.premium_series||[]).forEach(v=>{if(v>0) prices.push(v)}); (S.discount_series||[]).forEach(v=>{if(v>0) prices.push(v)}); projPath.forEach((p,k)=>{const slot=bars.length+k; if(slot>=windowStart&&slot<windowStart+viewLen) prices.push(parseFloat(p.price))}); if(bb){for(let pi=0;pi<bb.periods;pi++){for(let i=_visLeft;i<_visRight;i++){const u=bb.upper[pi][i], l=bb.lower[pi][i]; if(isFinite(u)) prices.push(u); if(isFinite(l)) prices.push(l)}}}; let mn=Math.min.apply(null,prices), mx=Math.max.apply(null,prices); if(!isFinite(mn)||!isFinite(mx)){ctx.fillStyle='#ff8888'; ctx.fillText('OHLCV bars have no valid prices (all NaN) - feed data is bad',20,40); return} if(mx===mn){mx=mn+1} const pad=(mx-mn)*0.08; mn-=pad; mx+=pad; const W=cv.width, H=cv.height, volH=showVol?50:0, plotH=H-volH-10; function y(p){return 10+(mx-p)/(mx-mn)*plotH} function xForSlot(slot){return (slot-windowStart+0.5)/viewLen*W}; ctx.strokeStyle='#1a2440'; ctx.beginPath(); for(let i=0;i<5;i++){const yy=10+i*plotH/4; ctx.moveTo(0,yy); ctx.lineTo(W,yy)}; ctx.stroke(); ctx.fillStyle='#aaccff'; ctx.font='10px monospace'; ctx.textAlign='left'; for(let i=0;i<5;i++){const yy=10+i*plotH/4; const pv=mx-(yy-10)/plotH*(mx-mn); ctx.fillText(pv.toFixed(2),4,yy-2)}; if(showVol){let mv=Math.max.apply(null,bars.map(b=>b.volume||0))||1; bars.forEach((b,i)=>{if(i<windowStart||i>=windowStart+viewLen) return; ctx.fillStyle=b.close>=b.open?'#0000ff':'#ff0000'; const h=(b.volume||0)/mv*volH; const xx=xForSlot(i); ctx.fillRect(xx-W/viewLen*0.4,H-h,W/viewLen*0.8,h)})}; if(bb){ctx.lineWidth=1; for(let pi=0;pi<bb.periods;pi++){const upArr=bb.upper[pi]; const loArr=bb.lower[pi]; ctx.strokeStyle=bb.upperColors[pi]; ctx.beginPath(); let started=false; for(let i=0;i<bars.length;i++){const bar=bars[i]; if(!bar||typeof bar.close!=='number'||!isFinite(bar.close)||bar.close<=0){started=false; continue} const v=upArr[i]; if(!isFinite(v)) {started=false; continue} const xx=xForSlot(i); const yy=y(v); if(!started){ctx.moveTo(xx,yy); started=true} else ctx.lineTo(xx,yy)}; ctx.stroke(); ctx.strokeStyle=bb.lowerColors[pi]; ctx.beginPath(); started=false; for(let i=0;i<bars.length;i++){const bar=bars[i]; if(!bar||typeof bar.close!=='number'||!isFinite(bar.close)||bar.close<=0){started=false; continue} const v=loArr[i]; if(!isFinite(v)) {started=false; continue} const xx=xForSlot(i); const yy=y(v); if(!started){ctx.moveTo(xx,yy); started=true} else ctx.lineTo(xx,yy)}; ctx.stroke()}}; bars.forEach((b,i)=>{if(i<windowStart||i>=windowStart+viewLen) return; const cx=xForSlot(i), bw=Math.max(2,W/viewLen*0.7); if(chartType==='LINE'){ctx.strokeStyle='#44ddff'; ctx.beginPath(); if(i>0) ctx.moveTo(xForSlot(i-1),y(bars[i-1].close)); else ctx.moveTo(cx,y(b.close)); ctx.lineTo(cx,y(b.close)); ctx.stroke(); return}; ctx.strokeStyle=b.close>=b.open?'#0000ff':'#ff0000'; ctx.fillStyle=ctx.strokeStyle; ctx.beginPath(); ctx.moveTo(cx,y(b.high)); ctx.lineTo(cx,y(b.low)); ctx.stroke(); ctx.fillRect(cx-bw/2,y(Math.max(b.open,b.close)),bw,Math.max(1,Math.abs(y(b.open)-y(b.close))))}); ctx.strokeStyle='rgba(170,102,255,0.5)'; ctx.setLineDash([4,4]); ctx.beginPath(); let st=false; const _prem=(S.premium_series||[]).slice(-bars.length); const _offP=Math.max(0,bars.length-_prem.length); _prem.forEach((v,i)=>{if(!v||v<=0){st=false; return} const xx=xForSlot(i+_offP); if(!st){ctx.moveTo(xx,y(v)); st=true} else ctx.lineTo(xx,y(v))}); ctx.stroke(); ctx.beginPath(); st=false; const _disc=(S.discount_series||[]).slice(-bars.length); const _offD=Math.max(0,bars.length-_disc.length); _disc.forEach((v,i)=>{if(!v||v<=0){st=false; return} const xx=xForSlot(i+_offD); if(!st){ctx.moveTo(xx,y(v)); st=true} else ctx.lineTo(xx,y(v))}); ctx.stroke(); ctx.setLineDash([]); (S.fvg||[]).forEach(f=>{const p=parseFloat(f.price); ctx.strokeStyle=(f.type==='top'?'#4488ff':'#ff4466'); ctx.setLineDash([6,4]); ctx.beginPath(); ctx.moveTo(0,y(p)); ctx.lineTo(W,y(p)); ctx.stroke(); ctx.setLineDash([])}); const ss=S.signal_status||{}; if(ss.trailing_stop_active){const p=parseFloat(ss.trailing_stop_price); if(!isNaN(p)&&p>0){ctx.strokeStyle='#ffaa44'; ctx.setLineDash([2,3]); ctx.beginPath(); ctx.moveTo(0,y(p)); ctx.lineTo(W,y(p)); ctx.stroke(); ctx.setLineDash([]); ctx.fillStyle='#ffaa44'; ctx.fillText('trail '+p.toFixed(2),4,y(p)-4)}}; (S.recent_signals||[]).forEach(sig=>{if(sig.kind!=='signal') return; const p=parseFloat(sig.price); if(isNaN(p)) return; ctx.fillStyle=sig.type==='BUY'?'#00ff88':sig.type==='SELL'?'#ff4466':'#ffaa44'; ctx.beginPath(); ctx.arc(W-20,y(p),5,0,2*Math.PI); ctx.fill()}); if(projPath.length){const meta=(S.projection.meta||{}); const lastClose=parseFloat(bars[bars.length-1].close); const startSlot=bars.length-1; const startX=xForSlot(startSlot); const startY=y(lastClose); const grad=ctx.createLinearGradient(0,10,0,10+plotH); grad.addColorStop(0,'rgba(170,102,255,0.22)'); grad.addColorStop(1,'rgba(170,102,255,0.02)'); ctx.fillStyle=grad; ctx.beginPath(); ctx.moveTo(startX,startY); projPath.forEach((pt,k)=>{ctx.lineTo(xForSlot(bars.length+k),y(parseFloat(pt.price)))}); const lastX=xForSlot(bars.length+projPath.length-1); ctx.lineTo(lastX,10+plotH); ctx.lineTo(startX,10+plotH); ctx.closePath(); ctx.fill(); ctx.lineWidth=4; ctx.strokeStyle='rgba(170,102,255,0.25)'; ctx.setLineDash([]); ctx.beginPath(); ctx.moveTo(startX,startY); projPath.forEach((pt,k)=>{ctx.lineTo(xForSlot(bars.length+k),y(parseFloat(pt.price)))}); ctx.stroke(); ctx.lineWidth=2; ctx.strokeStyle='#cc88ff'; ctx.setLineDash([6,4]); ctx.beginPath(); ctx.moveTo(startX,startY); projPath.forEach((pt,k)=>{ctx.lineTo(xForSlot(bars.length+k),y(parseFloat(pt.price)))}); ctx.stroke(); ctx.setLineDash([]); ctx.lineWidth=1; if(rightEdge<=bars.length&&projPath.length){ctx.fillStyle='rgba(20,10,40,0.92)'; ctx.fillRect(W-210,14,206,20); ctx.fillStyle='#cc88ff'; ctx.font='11px monospace'; ctx.textAlign='left'; ctx.fillText('ARC -> '+projPath.length+' bars off-screen, drag left',W-204,28)} const seamX=(bars.length-windowStart)/viewLen*W; if(seamX>=0&&seamX<=W){ctx.strokeStyle='rgba(170,102,255,0.8)'; ctx.setLineDash([2,3]); ctx.beginPath(); ctx.moveTo(seamX,10); ctx.lineTo(seamX,10+plotH); ctx.stroke(); ctx.setLineDash([]); ctx.fillStyle='#cc88ff'; ctx.font='10px monospace'; ctx.textAlign='left'; ctx.fillText('-> forward',Math.min(seamX+4,W-70),20)}; const endPrice=projPath[projPath.length-1].price; const label=((meta.kind||'arc')+' '+(S.projection.trigger||'')+' -> '+endPrice).trim(); ctx.font='11px monospace'; const tw=ctx.measureText(label).width+12; let lx=lastX+6; if(lx+tw>W) lx=W-tw-2; let ly=y(parseFloat(endPrice))-18; if(ly<12) ly=12; ctx.fillStyle='rgba(20,10,40,0.9)'; ctx.fillRect(lx,ly,tw,16); ctx.fillStyle='#cc88ff'; ctx.textAlign='left'; ctx.fillText(label,lx+6,ly+12)}; if(cross.x!=null){ctx.strokeStyle='#6688aa'; ctx.setLineDash([3,3]); ctx.beginPath(); ctx.moveTo(cross.x,0); ctx.lineTo(cross.x,H); ctx.moveTo(0,cross.y); ctx.lineTo(W,cross.y); ctx.stroke(); ctx.setLineDash([])}}
function drawSubPanels(){const stack=document.getElementById('subPanelStack'); stack.innerHTML=''; subPanels.forEach(name=>{const div=document.createElement('div'); div.className='panel'; div.innerHTML='<b>'+name+'</b> <button onclick="subPanels=subPanels.filter(x=>x!==\\''+name+'\\');render()">Remove</button><canvas width=900 height=90></canvas>'; stack.appendChild(div); const cv=div.querySelector('canvas'); const ctx=cv.getContext('2d'); const series=(S.indicators||{})[name]||[]; if(!series.length) return; const mn=Math.min.apply(null,series), mx=Math.max.apply(null,series)||mn+1; ctx.strokeStyle='#44ffcc'; ctx.beginPath(); series.forEach((v,i)=>{const xx=i/Math.max(series.length-1,1)*cv.width; const yy=10+(mx-v)/(mx-mn)*70; if(i===0) ctx.moveTo(xx,yy); else ctx.lineTo(xx,yy)}); ctx.stroke()})}
document.getElementById('chartCanvas').addEventListener('mousemove',e=>{if(_pan.active) return; const r=e.target.getBoundingClientRect(); cross.x=(e.clientX-r.left)/r.width*900; cross.y=(e.clientY-r.top)/r.height*320; const bars=_aggCache||aggregate(S?S.ohlcv||[]:[],TF); if(!bars.length) return; const viewLen=Math.max(1,visibleBars); const windowStart=(bars.length-offsetBars)-viewLen; const slot=windowStart+Math.floor(cross.x/900*viewLen); const b=bars[slot]; if(b){document.getElementById('crosshairReadout').textContent='OHLC: '+b.open+' / '+b.high+' / '+b.low+' / '+b.close+'  Vol: '+b.volume} else if(S&&S.projection&&S.projection.path){const k=slot-bars.length; const pt=S.projection.path[k]; document.getElementById('crosshairReadout').textContent=pt?('ARC step '+(k+1)+' price '+pt.price):'Hover chart'} else {document.getElementById('crosshairReadout').textContent='Hover chart'} drawChart()});
const _cv=document.getElementById('chartCanvas');
_cv.addEventListener('pointerdown',_panStart);
_cv.addEventListener('pointermove',_panMove);
_cv.addEventListener('pointerup',_panEnd);
_cv.addEventListener('pointercancel',_panEnd);
_cv.addEventListener('pointerleave',e=>{if(_pan.active) _panEnd(e)});
_cv.addEventListener('contextmenu',e=>{if(_pan.active||_pan.armed) e.preventDefault()});

let _fetchInFlight=false; async function fetchState(){if(_fetchInFlight) return; _fetchInFlight=true; try{const s=await api('api/state'); if(s.error){setConn('server: '+s.error,'warn'); S=s; try{render()}catch(e){drawError(s.error)} return} if(s.projection&&s.projection.computed_at){if(_heldProjectionComputedAt===s.projection.computed_at&&_heldProjection){s.projection=_heldProjection} else {_heldProjection=s.projection; _heldProjectionComputedAt=s.projection.computed_at}} S=s; if(S.symbol!==_lastAutoScrollSymbol){_lastAutoScrollSymbol=S.symbol; _autoScrolledToProjection=false} if(!_autoScrolledToProjection&&showArc&&S.projection&&Array.isArray(S.projection.path)&&S.projection.path.length>0){offsetBars=-S.projection.path.length; _autoScrolledToProjection=true; clampOffsetBars()} if((S.ohlcv||[]).length===0) setConn('connected - 0 bars (feed/seed)','warn'); else setConn('connected - '+(S.ohlcv||[]).length+' bars',''); render()}catch(e){setConn('state fetch failed: '+e,'warn'); drawError(String(e))}finally{_fetchInFlight=false}}
syncBbToggleUi(); syncArcToggleUi(); clampOffsetBars();
fetchState(); setInterval(fetchState,5000);

</script>
"""

class _H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, fmt, *args):
        return
    def _send_json(self, code, payload):
        try:
            body = json.dumps(payload, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass
    def _read_json(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except Exception:
            n = 0
        if not n:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode() or "{}")
        except Exception:
            return {}
    def _check_control_auth(self, body):
        # B-fixed (\u00a77.1) read-vs-write auth asymmetry, intentional: GET
        # reads are unauthenticated by design (this server binds 127.0.0.1
        # only). Only writes go through this check - POST / DELETE control
        # endpoints require ENABLE_DASHBOARD_CONTROLS=1 AND a matching
        # DASHBOARD_TOKEN (JSON body `token` or X-Dashboard-Token header).
        # POST /handshake is the one write that does NOT use this check.
        if not CONTROLS_ENABLED:
            return False
        import hmac
        tok = str(body.get("token") or self.headers.get("X-Dashboard-Token") or "")
        if not DASHBOARD_TOKEN:
            return False
        return hmac.compare_digest(tok, DASHBOARD_TOKEN)
    def do_GET(self):
        raw_path = self.path.split("?")[0]
        path = re.sub(r"^/proxy/\d+", "", raw_path) or "/"
        if len(path) > 1 and path.endswith("/"):
            path = path.rstrip("/") or "/"
        try:
            if path in ("/", "/index.html"):
                try:
                    body = HTML.encode()
                    self.send_response(200); self.send_header("Content-Type", "text/html; charset=utf-8"); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
            if path == "/health":
                st = _state(); ohlcv_n = int(st.get("ohlcv_count", 0)) if isinstance(st, dict) else 0
                self._send_json(200, {"ok": True, "dashboard": "twa-like", "simulated": True, "bot_relay": "getUpdates-polling", "ohlcv_count": ohlcv_n, "bars": ohlcv_n, "price": st.get("price", "") if isinstance(st, dict) else "", "symbol": st.get("symbol", "") if isinstance(st, dict) else "", "last_price_update": st.get("updated", "") if isinstance(st, dict) else "", "stale": ohlcv_n == 0, "engine_initialized": bool(st.get("engine_initialized", False)) if isinstance(st, dict) else False, "signal_count": int(st.get("signal_count", 0)) if isinstance(st, dict) else 0, "bar_close_count": int(st.get("bar_close_count", 0)) if isinstance(st, dict) else 0, "provider": st.get("provider", "") if isinstance(st, dict) else ""}); return
            if path == "/api/state":
                self._send_json(200, _state()); return
            if path == "/toasts":
                from urllib.parse import urlparse, parse_qs
                qs = parse_qs(urlparse(self.path).query); since = (qs.get("since") or [None])[0]
                # POST-AUDIT FIX: an unparsable since used to silently
                # fall back to the last 40 toasts. Reject it instead so
                # a polling client cannot mistake a fallback for fresh data.
                if since is not None:
                    try:
                        int(since)
                    except Exception:
                        self._send_json(400, {"error": "invalid_since", "detail": f"since must be an integer seq, got: {since}", "simulated": True}); return
                self._send_json(200, _toast_state(since)); return
            if path == "/signals":
                st = _state(); sig_hist = st.get("recent_signals", []) if isinstance(st, dict) else []
                self._send_json(200, {"symbol": st.get("symbol", "") if isinstance(st, dict) else "", "signals": sig_hist, "count": len(sig_hist), "last_signal_at": st.get("last_signal_at", "") if isinstance(st, dict) else "", "signal_status": st.get("signal_status", {}) if isinstance(st, dict) else {}, "recent": sig_hist, "simulated": True}); return
            if path == "/ohlcv":
                rows = _ohlcv_list(200); st = _state()
                self._send_json(200, {"bars": rows, "ohlcv": rows, "count": len(rows), "symbol": st.get("symbol", "") if isinstance(st, dict) else "", "provider": st.get("provider", "") if isinstance(st, dict) else "", "simulated": True}); return
            if path == "/bollinger":
                closes = [r["close"] for r in _ohlcv_list(200)]
                self._send_json(200, {"periods": list(BOLLINGER_PERIODS), "mult": BOLLINGER_MULT, "upper_color": BOLLINGER_UPPER_COLOR, "lower_color": BOLLINGER_LOWER_COLOR, "closes": closes, "family": _bollinger_family(closes), "simulated": True}); return
            if path == "/fvg":
                fl = _fvg_list(); self._send_json(200, {"fvgs": fl, "fvg": fl, "count": len(fl), "simulated": True}); return
            if path == "/indicators":
                from urllib.parse import urlparse, parse_qs
                qs = parse_qs(urlparse(self.path).query); name = (qs.get("name") or ["RSI"])[0]
                series = []
                try:
                    if ENGINE is not None: series = ENGINE.get_indicator_series(name, 80)
                except Exception: pass
                self._send_json(200, {"name": name, "series": series, "count": len(series), "simulated": True}); return
            if path == "/regime-map":
                st = _state(); self._send_json(200, {"regime_map": st.get("regime_map"), "simulated": True}); return
            if path == "/miniapp-state":
                self._send_json(200, _state()); return
            if path == "/log":
                logs = _log_list(); self._send_json(200, {"logs": logs, "log": logs, "count": len(logs), "simulated": True}); return
            if path == "/status":
                self._send_json(200, _do_control("status", {})); return
            if path == "/orders":
                self._send_json(200, _do_control("orders", {})); return
            if path == "/settings":
                self._send_json(200, _do_control("settings", {})); return
            if path == "/projection":
                try:
                    if ENGINE is not None:
                        proj = dict(ENGINE.get_projection()); proj["simulated"] = True; self._send_json(200, proj); return
                except Exception: pass
                self._send_json(200, _do_control("projection", {})); return
            if path == "/diagnostics":
                st = _state(); self._send_json(200, {"diagnostics": st.get("signal_status"), "symbol": st.get("symbol"), "price": st.get("price"), "provider": st.get("provider"), "ohlcv_count": st.get("ohlcv_count"), "signal_count": st.get("signal_count"), "simulated": True}); return
            if path == "/handshake":
                # GET is liveness only: it does NOT authenticate a user.
                # Real auth is POST /handshake with signed initData.
                self._send_json(200, {"ok": True, "authenticated": False, "simulated": True, "dashboard": "twa-like", "bot_relay": "getUpdates-polling"}); return
            self._send_json(404, {"error": "not_found", "path": path})
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            try:
                self._send_json(500, {"error": str(e)})
            except Exception:
                pass
    def do_POST(self):
        raw_path = self.path.split("?")[0]
        path = re.sub(r"^/proxy/\d+", "", raw_path) or "/"
        if len(path) > 1 and path.endswith("/"):
            path = path.rstrip("/") or "/"
        body = self._read_json()
        try:
            if path == "/handshake":
                # FIX (handshake): verify initData signature. The old code
                # returned ok=True with whatever user_id/username the
                # caller put in the body, so {"user_id":"999",
                # "username":"attacker","initData":"FAKE"} was accepted.
                # Now: no valid signature -> 401. The trusted identity is
                # the `user` inside the signed initData, not body fields.
                init = body.get("initData") or body.get("init_data") or ""
                user, err = _verify_telegram_init_data(init, _bot_token_for_handshake())
                if err:
                    self._send_json(401, {"ok": False, "error": err, "simulated": True}); return
                self._send_json(200, {"ok": True, "user_id": str(user.get("id", "")), "username": str(user.get("username", "") or ""), "first_name": str(user.get("first_name", "") or ""), "initData_present": True, "simulated": True}); return
            if path == "/api/control":
                if not self._check_control_auth(body):
                    self._send_json(403, {"error": "controls_disabled_or_bad_token", "hint": "Set ENABLE_DASHBOARD_CONTROLS=1 and DASHBOARD_TOKEN, then send token in body or X-Dashboard-Token header."}); return
                action = body.get("action", ""); params = {k: v for k, v in body.items() if k not in ("action", "token")}
                self._send_json(200, _do_control(action, params)); return
            if path == "/projection/refresh":
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("projection", {})); return
            if path == "/symbol":
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("symbol", body)); return
            # B-fixed (\u00a77.3): POST /order is singular only. The old plural
            # alias POST /orders is removed - it falls through to the 404
            # not_found at the end of do_POST. GET /orders (read-only, above)
            # is unaffected.
            if path == "/order":
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("order", body)); return
            if path == "/order/close":
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("close", body)); return
            if path == "/reset":
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("reset", {})); return
            if path == "/settings":
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("apply_settings", body)); return
            if path == "/fvg":
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                if str(body.get("action", "")).lower() in ("clear", "delete"): self._send_json(200, _do_control("fvg_clear", {})); return
                self._send_json(200, _do_control("fvg_add", body)); return
            self._send_json(404, {"error": "not_found", "path": path})
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            try: self._send_json(500, {"error": str(e)})
            except Exception: pass
    def do_DELETE(self):
        # B-fixed: same path normalisation as do_GET/do_POST (proxy prefix
        # strip + trailing-slash strip) so DELETE /fvg/<id> works under
        # /proxy/8080/ too. Unknown DELETE routes -> 404 not_found; there
        # is no 405 anywhere in Fixed B.
        raw_path = self.path.split("?")[0]
        path = re.sub(r"^/proxy/\d+", "", raw_path) or "/"
        if len(path) > 1 and path.endswith("/"):
            path = path.rstrip("/") or "/"
        try:
            if path == "/fvg":
                body = self._read_json()
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("fvg_clear", {})); return
            if path == "/orders":
                # B-fixed (\u00a77.4): DELETE /orders closes ALL open orders
                # -> 200 close_order(all=True) result. GET /orders (read-only)
                # is unaffected.
                body = self._read_json()
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                self._send_json(200, _do_control("close", {"ticket": "all"})); return
            m = re.fullmatch(r"/fvg/(-?\d+)", path)
            if m:
                # B-fixed (\u00a77.4): DELETE /fvg/<id> removes the single
                # anchor at merged-list index <id>. 200 + removed entry on
                # success; 404 {"error": "fvg_not_found"} when the index
                # does not exist. A non-numeric /fvg/<x> is not this route
                # - it falls through to the generic 404 not_found below.
                body = self._read_json()
                if not self._check_control_auth(body): self._send_json(403, {"error": "controls_disabled_or_bad_token"}); return
                removed = _delete_fvg_at(int(m.group(1)))
                if removed is None:
                    self._send_json(404, {"error": "fvg_not_found", "id": m.group(1), "simulated": True}); return
                fl = _fvg_list()
                self._send_json(200, {"ok": True, "removed": removed, "fvg": fl, "fvgs": fl, "count": len(fl), "simulated": True}); return
            self._send_json(404, {"error": "not_found", "path": path})
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as e:
            try: self._send_json(500, {"error": str(e)})
            except Exception: pass
    def do_OPTIONS(self):
        self.send_response(200); self.send_header("Access-Control-Allow-Origin", "*"); self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS"); self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Dashboard-Token"); self.end_headers()

def start(engine, port=8080, controls=False, token=""):
    global ENGINE, CONTROLS_ENABLED, DASHBOARD_TOKEN, SYMBOL_MAP
    ENGINE = engine
    CONTROLS_ENABLED = bool(controls)
    DASHBOARD_TOKEN = str(token or "")
    try:
        import __main__ as _m
        SYMBOL_MAP = getattr(_m, "SYMBOL_MAP", {}) or {}
    except Exception:
        pass
    server = ThreadingHTTPServer(("127.0.0.1", int(port)), _H)
    t = threading.Thread(target=server.serve_forever, name="aei-dashboard", daemon=True)
    t.start()
    return server


if __name__ == "__main__":
    import sys
    print("dashboard.py is not standalone. Run: bash run.sh  (which runs python3 main.py)", file=sys.stderr)
    print("python3 dashboard.py alone serves nothing by design - the engine lives in main.py.", file=sys.stderr)
    sys.exit(2)
