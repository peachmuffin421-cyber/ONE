# Æ Fusion — Single Repo (Fixed B) — main.py
# POST-AUDIT FIXES (audit follow-up, this file):
#  1. fvg_clear now clears ENGINE anchors too (BL/BL_type/FVG/bL) and
#     returns the merged engine+manual list on every path - the old code
#     cleared manual anchors only but returned [], implying empty.
#  2. fvg_add rejects a non-numeric price (invalid_price) and normalises
#     type "bottom" -> "bott"; fvg_add now also returns the merged list.
#  3. _normalize() now writes the IHKk/IHKt series (like ATR/StdDev in
#     _unify), so get_indicator_series("IchimokuK"/"IchimokuT") is no
#     longer always [].
#  4. FeedClient._get(): equities no longer need SYMBOL_MAP membership
#     to try Stooq first - any non-FX/index, non-futures symbol tries
#     Stooq then Yahoo, matching the spec ("equities: Stooq then Yahoo").
# Fixed B changes (see B-fixed.md §5, §10): H/L-gated _signal (no NEUTRAL
# records/toasts/counts); inverted signal/execution alert calls removed and
# the alert methods deleted; dead alert-delivery flag and dead IndicatorState
# removed; indicator null contract via _iA_computed_cols (get_indicator_series
# + /indicators action return None for columns _normalize never computed);
# PUSH_DEDUP_WINDOW_MS default 800. Everything else is unchanged from the
# uploaded main.py.
# main.py - UPDATED: console-disconnect fix (output-only)
#  - LOG_LEVEL env controls console verbosity (default INFO)
#  - Console INFO suppressed during 200-bar history replay (ring /log still keeps all records)
#  - Dashboard link printed once at startup + every 10 iterations, not every iteration
#  - Duplicate logger.info for dashboard preview/OFF removed (print already shows it)
#  - No engine / signal / FVG / projection / order logic changed
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
AE EA - Single Repo (main.py)
Single repo, one process, no worker agent, no webhook. Telegram bot is the relay.

- Feed: direct Kraken -> Binance -> CoinGecko -> Yahoo (crypto),
  Stooq -> Yahoo (equities/futures), Yahoo (FX/indices). No Cloudflare Worker.
- Telegram: outbound-only POST to https://api.telegram.org/bot<token>/sendMessage
  via stdlib urllib. Inbound via getUpdates polling (outbound HTTPS, no inbound port).
- Credentials: TELEGRAM_BOT_TOKEN is prompt-only, every run (hidden via
  getpass), exported in memory for this run only, NEVER written to disk.
  All other vars (TELEGRAM_CHAT_ID, SYMBOL, UPDATE_INTERVAL, ENABLE_DASHBOARD,
  DASHBOARD_PORT, ENABLE_DASHBOARD_CONTROLS, DASHBOARD_TOKEN) are persisted
  by run.sh in .env and loaded from env/.env. This file itself never writes
  any file.
- Dashboard: optional, in dashboard.py. Started only when ENABLE_DASHBOARD=1.
  Binds 127.0.0.1 only. main() prints its preview + loopback links FIRST
  (before OnInit), verifies /health, and re-prints the link as the last
  line after EVERY iteration so it stays ahead of the cursor.
- Engine / indicators / execution / FVG / arc projection: unchanged in behaviour
  from the audited port. De-duplicated: every top-level def/class appears once.
"""
__version__ = "final"




import json

import math

import os

import queue

import sys
import getpass


import logging


import threading

import time


import urllib.parse

import urllib.request

import urllib.error

from collections import deque



from dataclasses import dataclass, field

from datetime import datetime

from typing import List, Dict, Optional, Tuple, Any

from fractions import Fraction as PyFraction

from decimal import Decimal, getcontext

getcontext().prec = 50

ARC_COHERENCE_TOLERANCE = 1e-6

def _compute_pi_decimal() -> Decimal:
    _saved_prec = getcontext().prec
    getcontext().prec = 60
    try:
        def atan_inv(n: int) -> Decimal:
            n_d = Decimal(n)
            n_sq = n_d * n_d
            term = Decimal(1) / n_d
            total = term
            sign = -1
            k = 1
            while True:
                term = term / n_sq
                add = term / Decimal(2 * k + 1)
                if add == 0:
                    break
                total = total + Decimal(sign) * add
                sign = -sign
                k += 1
                if k > 1000:
                    break
            return total
        pi_val = Decimal(16) * atan_inv(5) - Decimal(4) * atan_inv(239)
    finally:
        getcontext().prec = _saved_prec
    return pi_val

_PI_D: Decimal = _compute_pi_decimal()

_TWO_PI_D: Decimal = _PI_D * Decimal(2)

_PI_FRAC: PyFraction = PyFraction(3141592653589793, 1000000000000000)

class Fraction:
    __slots__ = ('_f',)

    def __init__(self, num=0, den=1):
        if isinstance(num, Fraction):
            self._f = num._f
        elif isinstance(num, PyFraction):
            self._f = num
        elif isinstance(num, int) and isinstance(den, int):
            if den == 0:
                raise ZeroDivisionError("Fraction denominator cannot be zero")
            self._f = PyFraction(num, den)
        else:
            try:
                self._f = PyFraction(str(num))
            except Exception:
                self._f = PyFraction(0)

    @staticmethod
    def _wrap(x):
        if isinstance(x, Fraction):
            return x
        return Fraction(x)

    @staticmethod
    def from_decimal_string(s):
        s = str(s).strip()
        if 'E' in s or 'e' in s:
            d = Decimal(s)
            sign, digits, exp = d.as_tuple()
            if not isinstance(exp, int):
                raise ValueError(f"unsupported Decimal exponent: {exp!r}")
            num = int(''.join(str(x) for x in digits)) * (-1 if sign else 1)
            den = 10 ** (-exp) if exp < 0 else 1
            if exp >= 0:
                num = num * (10 ** exp)
                den = 1
            return Fraction(num, den)
        return Fraction.from_string(s)

    @staticmethod
    def from_string(s):
        s = str(s).strip()
        if '/' in s:
            parts = s.split('/')
            return Fraction(int(parts[0]), int(parts[1]))
        if '.' in s:
            sign = -1 if s.startswith('-') else 1
            s_abs = s.lstrip('-')
            int_part, frac_part = s_abs.split('.')
            scale = 10 ** len(frac_part)
            num = int(int_part + frac_part) * sign
            return Fraction(num, scale)
        return Fraction(int(s), 1)

    @staticmethod
    def zero():
        return Fraction(0, 1)

    @staticmethod
    def one():
        return Fraction(1, 1)

    def num(self):
        return self._f.numerator

    def den(self):
        return self._f.denominator

    def is_zero(self):
        return self._f.numerator == 0

    def is_integer(self):
        return self._f.denominator == 1

    def sign(self):
        n = self._f.numerator
        return (n > 0) - (n < 0)

    def abs(self):
        return Fraction(abs(self._f.numerator), self._f.denominator)

    def neg(self):
        return Fraction(-self._f.numerator, self._f.denominator)

    def __add__(self, other):
        o = Fraction._wrap(other)
        return Fraction(self._f + o._f)

    def __radd__(self, other):
        return self.__add__(other)

    def __sub__(self, other):
        o = Fraction._wrap(other)
        return Fraction(self._f - o._f)

    def __rsub__(self, other):
        o = Fraction._wrap(other)
        return Fraction(o._f - self._f)

    def __mul__(self, other):
        o = Fraction._wrap(other)
        return Fraction(self._f * o._f)

    def __rmul__(self, other):
        return self.__mul__(other)

    def __truediv__(self, other):
        o = Fraction._wrap(other)
        if o._f.numerator == 0:
            raise ZeroDivisionError("Fraction division by zero")
        return Fraction(self._f / o._f)

    def __neg__(self):
        return Fraction(-self._f.numerator, self._f.denominator)

    def __pos__(self):
        return self

    def __eq__(self, other):
        try:
            o = Fraction._wrap(other)
            return self._f == o._f
        except Exception:
            return False

    def __lt__(self, other):
        o = Fraction._wrap(other)
        return self._f < o._f

    def __le__(self, other):
        o = Fraction._wrap(other)
        return self._f <= o._f

    def __gt__(self, other):
        o = Fraction._wrap(other)
        return self._f > o._f

    def __ge__(self, other):
        o = Fraction._wrap(other)
        return self._f >= o._f

    def __hash__(self):
        return hash(self._f)

    def to_decimal(self) -> Decimal:
        return Decimal(self._f.numerator) / Decimal(self._f.denominator)

    def to_float(self) -> float:
        return float(self._f.numerator) / float(self._f.denominator)

    def __str__(self):
        if self._f.denominator == 1:
            return str(self._f.numerator)
        return f"{self._f.numerator}/{self._f.denominator}"

    def __repr__(self):
        return f"Fraction({self._f.numerator}/{self._f.denominator})"

def _dec_to_frac_exact(d: Decimal) -> PyFraction:
    """Lift a Decimal to an exact PyFraction via its digit tuple.
    No float64 round-trip. This is the C-3 primitive: it allows the
    indicator value (a Decimal constructed from a float64 in
    _normalize) to be compared against the exact rational threshold
    without a ±1 ULP flip at the seam."""
    if not isinstance(d, Decimal):
        d = Decimal(str(d))
    if d.is_zero():
        return PyFraction(0, 1)
    sign, digits, exp = d.as_tuple()
    if not isinstance(exp, int):
        return PyFraction(0, 1)
    int_val = 0
    for digit in digits:
        int_val = int_val * 10 + digit
    if sign:
        int_val = -int_val
    if exp < 0:
        return PyFraction(int_val, 10 ** (-exp))
    return PyFraction(int_val * (10 ** exp), 1)

def _cmp_frac(dec_value: Decimal, frac_threshold: PyFraction) -> int:
    """Return -1, 0, or 1 as dec_value <, ==, or > frac_threshold.
    Exact rational comparison. No float64 round-trip."""
    a = _dec_to_frac_exact(dec_value)
    if a < frac_threshold:
        return -1
    if a > frac_threshold:
        return 1
    return 0

def _md_escape(value) -> str:
    if value is None:
        return "—"
    s = str(value)
    out_chars = []
    for ch in s:
        if ch == '\\':
            out_chars.append('\\\\')
        elif ch == '*':
            out_chars.append('\\*')
        elif ch == '_':
            out_chars.append('\\_')
        elif ch == '`':
            out_chars.append('\\`')
        elif ch == '[':
            out_chars.append('\\[')
        elif ch == ']':
            out_chars.append('\\]')
        elif ch == '<':
            out_chars.append('&lt;')
        elif ch == '>':
            out_chars.append('&gt;')
        else:
            out_chars.append(ch)
    return ''.join(out_chars)

_CS_VALUE_MAP: Dict[str, str] = {
    "BUY": "↑",
    "SELL": "↓",
    "NEUTRAL": "⊙",
    "ACTIVE": "𝒜₃",
    "INACTIVE": "𝒜₄",
    "ON": "𝒜₃",
    "OFF": "𝒜₄",
    "UP": "↟",
    "DOWN": "↡",
    "LONG": "↑",
    "SHORT": "↓",
    "CLOSE": "𝒞_Close",
    "NONE": "𝒩",
    "FLYING": "↟",
    "FALLING": "↡",
    "WAIT/DECERN": "⋯",
    "YES": "⟦𝒴⟧",
    "NO": "⟦𝒩⟧",
    "TRUE": "⟦𝒯⟧",
    "FALSE": "⟦ℱ⟧",
    "BULLISH": "𝒮_Bull",
    "BEARISH": "𝒮_Bear",
    "UNKNOWN": "𝒰",
    "STABLE": "𝒮_Stable",
}

def _cs(value) -> str:
    """C-2: Translate a natural-language value-string to its CS notation.
    Idempotent: an already-CS string is returned unchanged. Falls through
    to the original string for values not in the map (so prices, ticket
    numbers, and free-text reasons pass through cleanly)."""
    if value is None:
        return "—"
    s = str(value).strip()
    if not s:
        return "—"
    upper = s.upper()
    if upper in _CS_VALUE_MAP:
        return _CS_VALUE_MAP[upper]
    return s

_EXEC_CS_MAP: Dict[str, str] = {
    "Bull": "𝒟_Bull", "Bear": "𝒟_Bear", "Whisky": "𝒲_Whisky",
    "Wine": "𝒲_Wine", "Watter": "𝒲_Watter", "Blood": "ℬ_Blood",
    "Hawk": "ℋ_Hawk", "Dove": "𝒟_Dove", "Diamond": "𝒟_Diamond",
    "Ruby": "ℛ_Ruby", "Top": "𝒯_Top", "Bott": "ℬ_Bott",
    "A": "𝒜", "B": "ℬ_Close",
    "ManualOrder": "ℳ_Order", "ManualClose": "ℳ_Close",
    "ManualOpen": "ℳ_Open", "Pending": "𝒫_Pending",
    "Long": "↑_Long", "Short": "↓_Short",
}

def _cs_exec(event: str) -> str:
    """m-6: Translate an execution event to CS notation, with a
    ℰ_<Event> fallback for unknown events (rather than passing raw)."""
    if event is None:
        return "ℰ_Unknown"
    if event in _EXEC_CS_MAP:
        return _EXEC_CS_MAP[event]
    return "ℰ_" + str(event)

# AUDIT DECISION (Sin/Sine, FF Family (c)): the "sin"/"sine" entries
# below are RESERVED forward-compatible CS glyphs — they are
# deliberately NOT emitted in Fixed B. Rationale: _on_goe/_on_toe
# already emit the single signal toast for the event (Fixed B push
# rule: one toast per signal event, no second alert toast for the
# same event), and the FF Sin.-vs-Sine. distinction is preserved in
# this port as the "Sig." vs "Sign." log lines in _on_goe/_on_toe.
# The FF's OnGaurd(-1) edge-case Sin/Sine block was therefore not
# ported as a second toast producer. The formatter branch, CS map,
# and dedup key keep sin/sine working if a future spec decision ever
# re-enables them as producers — do not delete them as "dead code"
# without that decision.
_ALERT_CS_MAP: Dict[str, str] = {
    "long": "𝒮_Long",
    "short": "𝒮_Short",
    "sin": "𝒮_sin",
    "sine": "𝒮_sine",
}

def _cs_alert(kind: str) -> str:
    """C-A2: Translate an alert sub-kind to its CS glyph."""
    if kind is None:
        return "𝒮_alert"
    if kind in _ALERT_CS_MAP:
        return _ALERT_CS_MAP[kind]
    return "𝒮_" + str(kind)

def _looks_like_reply_error(desc: str) -> bool:
    if not desc:
        return False
    d = desc.lower()
    if 'reply' in d:
        return True
    if 'replied' in d:
        return True
    if 'message to be replied' in d:
        return True
    if 'reply_to_message_id' in d:
        return True
    if 'reply message not found' in d:
        return True
    if 'message_id_invalid' in d:
        return True
    return False

def _looks_like_parse_error(desc: str) -> bool:
    if not desc:
        return False
    d = desc.lower()
    if 'parse' in d:
        return True
    if 'entities' in d:
        return True
    if 'entity' in d:
        return True
    if 'unsupported start tag' in d:
        return True
    if 'unsupported end tag' in d:
        return True
    if 'unexpected end of' in d:
        return True
    if 'can\'t find end' in d:
        return True
    if 'can\'t parse' in d:
        return True
    if 'markdown' in d:
        return True
    return False

def _looks_like_length_error(desc: str) -> bool:
    if not desc:
        return False
    d = desc.lower()
    if 'too long' in d:
        return True
    if 'message is too long' in d:
        return True
    if 'text is too long' in d:
        return True
    if '4096' in d:
        return True
    return False

COMMISSION: Decimal = Decimal('0.0')

STOP_LOSS: Decimal = Decimal('0.0')

TAKE_PROFIT: Decimal = Decimal('0.0')

LOT_SIZE: Decimal = Decimal('0.01')

SLIPPAGE: int = 100

MAX_PERIOD: int = 60

MIN_PERIOD: int = 3

X_PERIOD: int = MAX_PERIOD + 2

Y_START: int = MIN_PERIOD - 2

MIN_HISTORY_WINDOW: int = 52

Memory: int = -1

MAX_MIN_GAP: int = int(os.getenv("MAX_MIN_GAP", "2"))

MIN_PERIOD_FLOOR: int = int(os.getenv("MIN_PERIOD_FLOOR", "3"))

MAX_PERIOD_MIN: int = MIN_PERIOD_FLOOR + MAX_MIN_GAP

MAX_PERIOD_MAX: int = 1000

MIN_PERIOD_MIN: int = MIN_PERIOD_FLOOR

MIN_PERIOD_MAX: int = 1000

ARC_PROJECTION_HORIZON: int = int(os.getenv("ARC_PROJECTION_HORIZON", "30"))

ARC_PROJECTION_STEP: int = int(os.getenv("ARC_PROJECTION_STEP", "1"))

_ARC_PROJECTION_DAMPING_RAW: str = os.getenv("ARC_PROJECTION_DAMPING", "0.94").strip()

try:
    ARC_PROJECTION_DAMPING_D: Decimal = Decimal(_ARC_PROJECTION_DAMPING_RAW)
    if not (Decimal('0.0') < ARC_PROJECTION_DAMPING_D < Decimal('1.0')):
        raise ValueError(
            f"ARC_PROJECTION_DAMPING must be in (0, 1); got {_ARC_PROJECTION_DAMPING_RAW!r}"
        )
except Exception as _arc_damp_exc:
    raise RuntimeError(
        f"ARC_PROJECTION_DAMPING could not be parsed as a Decimal in (0, 1): "
        f"{_ARC_PROJECTION_DAMPING_RAW!r} ({_arc_damp_exc})"
    ) from _arc_damp_exc

F_THRESHOLD: Fraction = Fraction(200, 3)

G_THRESHOLD: Fraction = Fraction(100, 3)

GF_TOLERANCE: Fraction = Fraction(40, 15)

F_THRESHOLD_D: Decimal = F_THRESHOLD.to_decimal()

G_THRESHOLD_D: Decimal = G_THRESHOLD.to_decimal()

GF_TOLERANCE_D: Decimal = GF_TOLERANCE.to_decimal()

F_PLUS_GF_D: Decimal = (F_THRESHOLD + GF_TOLERANCE).to_decimal()

G_MINUS_GF_D: Decimal = (G_THRESHOLD - GF_TOLERANCE).to_decimal()

F_PLUS_GF_FRAC: PyFraction = F_THRESHOLD._f + GF_TOLERANCE._f

G_MINUS_GF_FRAC: PyFraction = G_THRESHOLD._f - GF_TOLERANCE._f

F_THRESHOLD_F64: float = float(F_THRESHOLD_D)

G_THRESHOLD_F64: float = float(G_THRESHOLD_D)

GF_TOLERANCE_F64: float = float(GF_TOLERANCE_D)

F_PLUS_GF_F: float = float(F_PLUS_GF_D)

G_MINUS_GF_F: float = float(G_MINUS_GF_D)

_DEFAULT_SYMBOL_DIGITS: Dict[str, int] = {
    "BTC-USD": 2, "ETH-USD": 2,
    "GRAM-USD": 3, "TON-USD": 3,
    "SOL-USD": 3, "LTC-USD": 3, "ETC-USD": 3, "QNT-USD": 3,
    "AAVE-USD": 3, "MKR-USD": 3, "YFI-USD": 3,
    "LINK-USD": 4, "DOT-USD": 4, "AVAX-USD": 4, "UNI-USD": 4,
    "ATOM-USD": 4, "NEAR-USD": 4, "FIL-USD": 4, "ICP-USD": 4,
    "ARB-USD": 4, "OP-USD": 4, "SUI-USD": 4, "APT-USD": 4,
    "INJ-USD": 4, "TIA-USD": 4, "SEI-USD": 4, "RNDR-USD": 4,
    "FET-USD": 4, "GRT-USD": 4, "IMX-USD": 4, "LDO-USD": 4,
    "CRV-USD": 4, "SNX-USD": 4, "COMP-USD": 4, "SUSHI-USD": 4,
    "BAL-USD": 4, "KNC-USD": 4, "ZRX-USD": 4, "BAT-USD": 4,
    "ENJ-USD": 4, "MANA-USD": 4, "SAND-USD": 4, "AXS-USD": 4,
    "GALA-USD": 4, "CHZ-USD": 4, "APE-USD": 4, "GMT-USD": 4,
    "LRC-USD": 4, "STORJ-USD": 4, "ANKR-USD": 4, "CVC-USD": 4,
    "OMG-USD": 4, "REN-USD": 4, "ZIL-USD": 4, "KSM-USD": 4,
    "GLMR-USD": 4, "MOVR-USD": 4, "ASTR-USD": 4, "CFX-USD": 4,
    "MASK-USD": 4, "DYDX-USD": 4, "GMX-USD": 4, "RPL-USD": 4,
    "BLUR-USD": 4, "ENS-USD": 4, "LQTY-USD": 4, "PENDLE-USD": 4,
    "MAGIC-USD": 4, "HIGH-USD": 4, "ID-USD": 4, "ARKM-USD": 4,
    "WLD-USD": 4, "EDU-USD": 4, "HOOK-USD": 4, "JTO-USD": 4,
    "BOME-USD": 4, "ETHFI-USD": 4, "ENA-USD": 4, "W-USD": 4,
    "OMNI-USD": 4, "REZ-USD": 4, "ZK-USD": 4, "STRK-USD": 4,
    "DYM-USD": 4, "ALT-USD": 4, "MANTA-USD": 4, "PIXEL-USD": 4,
    "PORTAL-USD": 4, "AEVO-USD": 4,
    "STX-USD": 4, "MINA-USD": 4, "FLOW-USD": 4, "EGLD-USD": 4,
    "XTZ-USD": 4, "ALGO-USD": 4, "VET-USD": 4, "THETA-USD": 4,
    "FTM-USD": 4, "ONE-USD": 4, "ROSE-USD": 4, "KAVA-USD": 4,
    "CELO-USD": 4, "IOTX-USD": 4, "CKB-USD": 4, "AR-USD": 4,
    "TAO-USD": 4, "1INCH-USD": 4, "OCEAN-USD": 4,
    "MEME-USD": 4, "MOG-USD": 4, "FLOKI-USD": 5,
    "AI-USD": 4, "EIGEN-USD": 4, "MOVE-USD": 4, "ME-USD": 4,
    "PNUT-USD": 4, "ACT-USD": 4, "GOAT-USD": 4, "MOODENG-USD": 4,
    "POPCAT-USD": 4, "NEIRO-USD": 5, "TURBO-USD": 5, "MEW-USD": 5,
    "BRETT-USD": 4, "TOSHI-USD": 5, "DEGEN-USD": 5,
    "CYBER-USD": 4, "RDNT-USD": 4, "MUBI-USD": 4, "BIGTIME-USD": 4,
    "NTRN-USD": 4, "SXP-USD": 4, "TRB-USD": 3, "UMA-USD": 4,
    "API3-USD": 4, "BAND-USD": 4, "CTSI-USD": 4, "NMR-USD": 3,
    "REQ-USD": 4, "POWR-USD": 4, "RLC-USD": 4, "OGN-USD": 4,
    "SNT-USD": 4, "MLN-USD": 3, "KEEP-USD": 4, "TBTC-USD": 5,
    "WAXL-USD": 4, "OSMO-USD": 4, "JUNO-USD": 4, "AKT-USD": 4,
    "SCRT-USD": 4, "DVPN-USD": 5, "IRIS-USD": 4, "CTK-USD": 4,
    "STRAX-USD": 4, "PUNDIX-USD": 4, "FXS-USD": 4, "FRAX-USD": 4,
    "CFG-USD": 4, "POLYX-USD": 4, "NODL-USD": 4, "ACH-USD": 5,
    "KEY-USD": 5, "DENT-USD": 5, "HOT-USD": 5, "COTI-USD": 4,
    "DUSK-USD": 4, "OXT-USD": 4, "RARI-USD": 4, "SUPER-USD": 4,
    "TRIBE-USD": 4, "TRU-USD": 4, "TVK-USD": 4, "UNFI-USD": 4,
    "VANRY-USD": 4, "VTHO-USD": 5, "WOO-USD": 4, "XAI-USD": 4,
    "XEC-USD": 5, "XNO-USD": 4, "YGG-USD": 4, "ZEN-USD": 3,
    "AMP-USD": 5, "ANT-USD": 4, "ARPA-USD": 4, "AUDIO-USD": 4,
    "BADGER-USD": 3, "BLZ-USD": 4, "BNT-USD": 4, "CELR-USD": 5,
    "CHR-USD": 4, "COCOS-USD": 5, "CQT-USD": 4, "CTXC-USD": 4,
    "DATA-USD": 5, "DCR-USD": 3, "DIA-USD": 4, "DOCK-USD": 5,
    "DODO-USD": 4, "DREP-USD": 5, "ELF-USD": 4, "ENG-USD": 4,
    "FIDA-USD": 4, "FLM-USD": 4, "FORTH-USD": 3, "FRONT-USD": 4,
    "FTT-USD": 4, "GAS-USD": 3, "GLM-USD": 4, "HIVE-USD": 4,
    "ICX-USD": 4, "ILV-USD": 3, "IOST-USD": 5, "JASMY-USD": 5,
    "LIT-USD": 4, "LOOM-USD": 4, "LPT-USD": 3, "LSK-USD": 4,
    "MBOX-USD": 4, "NKN-USD": 4, "OG-USD": 3, "ONT-USD": 4,
    "PAXG-USD": 2, "PERP-USD": 4, "POLS-USD": 4, "POLY-USD": 5,
    "POND-USD": 4, "PROM-USD": 3, "QKC-USD": 5, "RAD-USD": 3,
    "RARE-USD": 4, "REP-USD": 3, "RIF-USD": 5, "RSR-USD": 5,
    "RUNE-USD": 3, "SFP-USD": 4, "SKL-USD": 4, "SLP-USD": 5,
    "SRM-USD": 4, "STMX-USD": 5, "TFUEL-USD": 5, "TWT-USD": 4,
    "WAN-USD": 4, "WNXM-USD": 3, "WRX-USD": 4, "XEM-USD": 4,
    "XVG-USD": 5, "XVS-USD": 3, "YFII-USD": 2,
    "XRP-USD": 5, "ADA-USD": 5, "DOGE-USD": 5, "MATIC-USD": 5,
    "XLM-USD": 5, "HBAR-USD": 5,
    "JUP-USD": 5, "PYTH-USD": 5,
    "PEPE-USD": 6, "SHIB-USD": 6, "WIF-USD": 6, "BONK-USD": 6,
    "USDT-USD": 4, "USDC-USD": 4, "DAI-USD": 4,
    "BNB-USD": 2, "OKB-USD": 3, "HT-USD": 3, "KCS-USD": 3,
    "BCH-USD": 2, "XMR-USD": 2, "DASH-USD": 3,
    "ZEC-USD": 3, "EOS-USD": 4, "TRX-USD": 5, "NEO-USD": 3,
    "IOTA-USD": 4, "QTUM-USD": 3, "DGB-USD": 5,
    "SC-USD": 5, "RVN-USD": 5, "KAS-USD": 5,
    "GC=F": 2, "CL=F": 2, "ZS=F": 2, "ZM=F": 2, "ZW=F": 2, "KE=F": 2,
    "HG=F": 2, "PL=F": 2, "PA=F": 2, "RB=F": 2, "HO=F": 2, "CC=F": 2,
    "KC=F": 2, "SB=F": 2, "CT=F": 2, "LH=F": 2, "LE=F": 2, "GF=F": 2,
    "ZO=F": 2, "ZR=F": 2, "ZL=F": 2, "ES=F": 2, "NQ=F": 2, "YM=F": 2,
    "RTY=F": 2, "ZB=F": 3, "ZN=F": 4, "ZF=F": 4, "ZT=F": 4, "ZQ=F": 4,
    "GE=F": 4, "SR3=F": 4, "TN=F": 4, "BZ=F": 2, "QM=F": 2, "QA=F": 2,
    "ZC=F": 2, "ZP=F": 2, "OJ=F": 2, "LBS=F": 2, "HE=F": 2, "ALI=F": 2,
    "NKD=F": 2, "VX=F": 2, "MES=F": 2, "MNQ=F": 2, "MYM=F": 2, "M2K=F": 2,
    "BTC=F": 2, "ETH=F": 2, "MBT=F": 2, "MET=F": 2,
    "DX=F": 3, "6E=F": 5, "6J=F": 5, "6B=F": 5, "6A=F": 5, "6C=F": 5,
    "6S=F": 5, "6N=F": 5, "6M=F": 5, "6Z=F": 5,
    "AD=F": 4, "CD=F": 4, "NE=F": 4, "SS=F": 4, "NI=F": 4, "PB=F": 4,
    "SN=F": 4,
    "EURUSD=X": 5, "GBPUSD=X": 5, "USDJPY=X": 3, "USDCHF=X": 5,
    "USDCAD=X": 5, "AUDUSD=X": 5, "NZDUSD=X": 5, "EURGBP=X": 5,
    "EURJPY=X": 3, "EURCHF=X": 5, "EURCAD=X": 5, "EURAUD=X": 5,
    "EURNZD=X": 5, "GBPJPY=X": 3, "GBPCHF=X": 5, "GBPCAD=X": 5,
    "GBPAUD=X": 5, "GBPNZD=X": 5, "AUDJPY=X": 3, "AUDCHF=X": 5,
    "AUDCAD=X": 5, "AUDNZD=X": 5, "NZDJPY=X": 3, "NZDCHF=X": 5,
    "NZDCAD=X": 5, "CADJPY=X": 3, "CADCHF=X": 5, "CHFJPY=X": 3,
    "USDSEK=X": 4, "USDNOK=X": 4, "USDDKK=X": 4, "USDPLN=X": 4,
    "USDHUF=X": 2, "USDCZK=X": 4, "USDTRY=X": 4, "USDMXN=X": 4,
    "USDZAR=X": 4, "USDSGD=X": 4, "USDHKD=X": 4, "USDCNH=X": 4,
    "USDINR=X": 4, "USDKRW=X": 2, "USDTWD=X": 3, "USDTHB=X": 3,
    "USDMYR=X": 4, "USDPHP=X": 3, "USDIDR=X": 1, "USDBRL=X": 4,
    "USDARS=X": 4, "USDCLP=X": 2,
    "^GSPC": 2, "^DJI": 2, "^IXIC": 2, "^RUT": 2, "^VIX": 2,
    "^FTSE": 2, "^GDAXI": 2, "^FCHI": 2, "^STOXX50E": 2,
    "^N225": 2, "^HSI": 2, "^KS11": 2, "^AXJO": 2, "^BSESN": 2,
    "^BVSP": 2, "^MXX": 2, "^TWII": 2, "^STI": 2,
}

def _load_symbol_digits() -> Dict[str, int]:
    raw = os.getenv("SYMBOL_DIGITS", "").strip()
    if not raw:
        return dict(_DEFAULT_SYMBOL_DIGITS)
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            out = dict(_DEFAULT_SYMBOL_DIGITS)
            for k, v in parsed.items():
                if isinstance(k, str) and isinstance(v, int) and v >= 0:
                    out[k] = v
            return out
    except Exception:
        pass
    return dict(_DEFAULT_SYMBOL_DIGITS)

SYMBOL_DIGITS: Dict[str, int] = _load_symbol_digits()

SYMBOL_DIGITS_DEFAULT: int = int(os.getenv("SYMBOL_DIGITS_DEFAULT", "2"))

TELEGRAM_BOT_TOKEN_ENV: str = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()

TELEGRAM_CHAT_ID_ENV = os.getenv("TELEGRAM_CHAT_ID", "").strip()
# Active credentials for this run. main() sets these from env or from the
# terminal prompt. _send_via_bot_api reads these, never the import-time
# snapshot alone, so a prompted run actually sends.
_ACTIVE_TOKEN: str = TELEGRAM_BOT_TOKEN_ENV
_ACTIVE_CHAT: str = TELEGRAM_CHAT_ID_ENV

LOG_BUFFER_SIZE: int = int(os.getenv("LOG_BUFFER_SIZE", "1000"))

TOAST_BUFFER_SIZE: int = int(os.getenv("TOAST_BUFFER_SIZE", "500"))

PUSH_ON_SIGNAL: bool = os.getenv("PUSH_ON_SIGNAL", "1").strip() in ("1", "true", "yes")

PUSH_ON_EXECUTION: bool = os.getenv("PUSH_ON_EXECUTION", "1").strip() in ("1", "true", "yes")

PUSH_ON_FVG: bool = os.getenv("PUSH_ON_FVG", "1").strip() in ("1", "true", "yes")

PUSH_ON_CLOSE: bool = os.getenv("PUSH_ON_CLOSE", "1").strip() in ("1", "true", "yes")

PUSH_DEDUP_WINDOW_MS: int = int(os.getenv("PUSH_DEDUP_WINDOW_MS", "800"))  # B-fixed: was 5000

SYMBOL: str = os.getenv("SYMBOL", "BTC-USD").strip() or "BTC-USD"

INTERVAL: str = "1m"

UPDATE_INTERVAL: int = int(os.getenv("UPDATE_INTERVAL", "30"))

SYMBOL_MAP = {
    "BTC-USD": "BTC-USD", "ETH-USD": "ETH-USD", "XRP-USD": "XRP-USD",
    "ADA-USD": "ADA-USD", "SOL-USD": "SOL-USD", "DOGE-USD": "DOGE-USD",
    "LTC-USD": "LTC-USD", "LINK-USD": "LINK-USD", "DOT-USD": "DOT-USD",
    "AVAX-USD": "AVAX-USD", "MATIC-USD": "MATIC-USD", "UNI-USD": "UNI-USD",
    "ATOM-USD": "ATOM-USD", "NEAR-USD": "NEAR-USD", "FIL-USD": "FIL-USD",
    "ETC-USD": "ETC-USD", "ICP-USD": "ICP-USD", "XLM-USD": "XLM-USD",
    "HBAR-USD": "HBAR-USD", "QNT-USD": "QNT-USD",
    "GRAM-USD": "GRAM-USD", "TON-USD": "TON-USD",
    "ARB-USD": "ARB-USD", "OP-USD": "OP-USD", "SUI-USD": "SUI-USD",
    "APT-USD": "APT-USD", "INJ-USD": "INJ-USD", "TIA-USD": "TIA-USD",
    "SEI-USD": "SEI-USD", "STX-USD": "STX-USD", "IMX-USD": "IMX-USD",
    "MINA-USD": "MINA-USD", "FLOW-USD": "FLOW-USD", "EGLD-USD": "EGLD-USD",
    "XTZ-USD": "XTZ-USD", "ALGO-USD": "ALGO-USD", "VET-USD": "VET-USD",
    "THETA-USD": "THETA-USD", "FTM-USD": "FTM-USD", "ONE-USD": "ONE-USD",
    "ZIL-USD": "ZIL-USD", "KSM-USD": "KSM-USD", "GLMR-USD": "GLMR-USD",
    "MOVR-USD": "MOVR-USD", "ASTR-USD": "ASTR-USD", "CFX-USD": "CFX-USD",
    "ROSE-USD": "ROSE-USD", "KAVA-USD": "KAVA-USD", "CELO-USD": "CELO-USD",
    "IOTX-USD": "IOTX-USD", "CKB-USD": "CKB-USD", "AR-USD": "AR-USD",
    "DYM-USD": "DYM-USD", "ALT-USD": "ALT-USD", "MANTA-USD": "MANTA-USD",
    "ZK-USD": "ZK-USD", "STRK-USD": "STRK-USD", "BLUR-USD": "BLUR-USD",
    "AAVE-USD": "AAVE-USD", "MKR-USD": "MKR-USD", "COMP-USD": "COMP-USD",
    "CRV-USD": "CRV-USD", "SNX-USD": "SNX-USD", "SUSHI-USD": "SUSHI-USD",
    "YFI-USD": "YFI-USD", "BAL-USD": "BAL-USD", "KNC-USD": "KNC-USD",
    "ZRX-USD": "ZRX-USD", "BAT-USD": "BAT-USD", "ENJ-USD": "ENJ-USD",
    "MANA-USD": "MANA-USD", "SAND-USD": "SAND-USD", "AXS-USD": "AXS-USD",
    "GALA-USD": "GALA-USD", "CHZ-USD": "CHZ-USD", "APE-USD": "APE-USD",
    "GMT-USD": "GMT-USD", "LRC-USD": "LRC-USD", "STORJ-USD": "STORJ-USD",
    "ANKR-USD": "ANKR-USD", "CVC-USD": "CVC-USD", "OMG-USD": "OMG-USD",
    "REN-USD": "REN-USD", "LDO-USD": "LDO-USD", "RPL-USD": "RPL-USD",
    "GMX-USD": "GMX-USD", "DYDX-USD": "DYDX-USD", "PENDLE-USD": "PENDLE-USD",
    "LQTY-USD": "LQTY-USD", "ENS-USD": "ENS-USD", "1INCH-USD": "1INCH-USD",
    "FET-USD": "FET-USD", "GRT-USD": "GRT-USD",
    "PEPE-USD": "PEPE-USD", "SHIB-USD": "SHIB-USD", "WIF-USD": "WIF-USD",
    "BONK-USD": "BONK-USD", "FLOKI-USD": "FLOKI-USD",
    "BOME-USD": "BOME-USD", "MOG-USD": "MOG-USD",
    "JUP-USD": "JUP-USD", "PYTH-USD": "PYTH-USD", "JTO-USD": "JTO-USD",
    "RNDR-USD": "RNDR-USD",
    "WLD-USD": "WLD-USD", "ARKM-USD": "ARKM-USD", "AI-USD": "AI-USD",
    "TAO-USD": "TAO-USD",
    "BCH-USD": "BCH-USD", "XMR-USD": "XMR-USD",
    "DASH-USD": "DASH-USD", "ZEC-USD": "ZEC-USD", "EOS-USD": "EOS-USD",
    "TRX-USD": "TRX-USD", "NEO-USD": "NEO-USD",
    "IOTA-USD": "IOTA-USD", "QTUM-USD": "QTUM-USD", "DGB-USD": "DGB-USD",
    "SC-USD": "SC-USD", "RVN-USD": "RVN-USD", "KAS-USD": "KAS-USD",
    "USDT-USD": "USDT-USD", "USDC-USD": "USDC-USD", "DAI-USD": "DAI-USD",
    "BNB-USD": "BNB-USD", "OKB-USD": "OKB-USD", "HT-USD": "HT-USD",
    "KCS-USD": "KCS-USD",
    "W-USD": "W-USD", "OMNI-USD": "OMNI-USD", "REZ-USD": "REZ-USD",
    "ETHFI-USD": "ETHFI-USD", "ENA-USD": "ENA-USD", "EIGEN-USD": "EIGEN-USD",
    "MOVE-USD": "MOVE-USD", "ME-USD": "ME-USD", "PNUT-USD": "PNUT-USD",
    "ACT-USD": "ACT-USD", "GOAT-USD": "GOAT-USD", "MOODENG-USD": "MOODENG-USD",
    "POPCAT-USD": "POPCAT-USD", "NEIRO-USD": "NEIRO-USD", "TURBO-USD": "TURBO-USD",
    "MEW-USD": "MEW-USD", "BRETT-USD": "BRETT-USD", "TOSHI-USD": "TOSHI-USD",
    "DEGEN-USD": "DEGEN-USD", "HIGH-USD": "HIGH-USD", "ID-USD": "ID-USD",
    "EDU-USD": "EDU-USD", "HOOK-USD": "HOOK-USD", "MAGIC-USD": "MAGIC-USD",
    "PIXEL-USD": "PIXEL-USD", "PORTAL-USD": "PORTAL-USD", "AEVO-USD": "AEVO-USD",
    "MASK-USD": "MASK-USD", "CYBER-USD": "CYBER-USD", "RDNT-USD": "RDNT-USD",
    "MUBI-USD": "MUBI-USD", "BIGTIME-USD": "BIGTIME-USD", "NTRN-USD": "NTRN-USD",
    "SXP-USD": "SXP-USD", "TRB-USD": "TRB-USD", "UMA-USD": "UMA-USD",
    "API3-USD": "API3-USD", "BAND-USD": "BAND-USD", "CTSI-USD": "CTSI-USD",
    "NMR-USD": "NMR-USD", "REQ-USD": "REQ-USD", "POWR-USD": "POWR-USD",
    "RLC-USD": "RLC-USD", "OGN-USD": "OGN-USD", "SNT-USD": "SNT-USD",
    "MLN-USD": "MLN-USD", "KEEP-USD": "KEEP-USD", "TBTC-USD": "TBTC-USD",
    "WAXL-USD": "WAXL-USD", "OSMO-USD": "OSMO-USD", "JUNO-USD": "JUNO-USD",
    "AKT-USD": "AKT-USD", "SCRT-USD": "SCRT-USD", "DVPN-USD": "DVPN-USD",
    "IRIS-USD": "IRIS-USD", "CTK-USD": "CTK-USD", "STRAX-USD": "STRAX-USD",
    "PUNDIX-USD": "PUNDIX-USD", "FXS-USD": "FXS-USD", "FRAX-USD": "FRAX-USD",
    "CFG-USD": "CFG-USD", "POLYX-USD": "POLYX-USD", "NODL-USD": "NODL-USD",
    "ACH-USD": "ACH-USD", "KEY-USD": "KEY-USD", "DENT-USD": "DENT-USD",
    "HOT-USD": "HOT-USD", "COTI-USD": "COTI-USD", "DUSK-USD": "DUSK-USD",
    "OXT-USD": "OXT-USD", "RARI-USD": "RARI-USD", "SUPER-USD": "SUPER-USD",
    "TRIBE-USD": "TRIBE-USD", "TRU-USD": "TRU-USD", "TVK-USD": "TVK-USD",
    "UNFI-USD": "UNFI-USD", "VANRY-USD": "VANRY-USD", "VTHO-USD": "VTHO-USD",
    "WOO-USD": "WOO-USD", "XAI-USD": "XAI-USD", "XEC-USD": "XEC-USD",
    "XNO-USD": "XNO-USD", "YGG-USD": "YGG-USD", "ZEN-USD": "ZEN-USD",
    "AMP-USD": "AMP-USD", "ANT-USD": "ANT-USD", "ARPA-USD": "ARPA-USD",
    "AUDIO-USD": "AUDIO-USD", "BADGER-USD": "BADGER-USD", "BLZ-USD": "BLZ-USD",
    "BNT-USD": "BNT-USD", "CELR-USD": "CELR-USD", "CHR-USD": "CHR-USD",
    "COCOS-USD": "COCOS-USD", "CQT-USD": "CQT-USD", "CTXC-USD": "CTXC-USD",
    "DATA-USD": "DATA-USD", "DCR-USD": "DCR-USD", "DIA-USD": "DIA-USD",
    "DOCK-USD": "DOCK-USD", "DODO-USD": "DODO-USD", "DREP-USD": "DREP-USD",
    "ELF-USD": "ELF-USD", "ENG-USD": "ENG-USD", "FIDA-USD": "FIDA-USD",
    "FLM-USD": "FLM-USD", "FORTH-USD": "FORTH-USD", "FRONT-USD": "FRONT-USD",
    "FTT-USD": "FTT-USD", "GAS-USD": "GAS-USD", "GLM-USD": "GLM-USD",
    "HIVE-USD": "HIVE-USD", "ICX-USD": "ICX-USD", "ILV-USD": "ILV-USD",
    "IOST-USD": "IOST-USD", "JASMY-USD": "JASMY-USD", "LIT-USD": "LIT-USD",
    "LOOM-USD": "LOOM-USD", "LPT-USD": "LPT-USD", "MBOX-USD": "MBOX-USD",
    "NKN-USD": "NKN-USD", "OG-USD": "OG-USD", "ONT-USD": "ONT-USD",
    "PAXG-USD": "PAXG-USD", "PERP-USD": "PERP-USD", "POLS-USD": "POLS-USD",
    "POLY-USD": "POLY-USD", "POND-USD": "POND-USD", "PROM-USD": "PROM-USD",
    "QKC-USD": "QKC-USD", "RAD-USD": "RAD-USD", "RARE-USD": "RARE-USD",
    "REP-USD": "REP-USD", "RIF-USD": "RIF-USD", "RSR-USD": "RSR-USD",
    "RUNE-USD": "RUNE-USD", "SFP-USD": "SFP-USD", "SKL-USD": "SKL-USD",
    "SLP-USD": "SLP-USD", "SRM-USD": "SRM-USD", "STMX-USD": "STMX-USD",
    "TFUEL-USD": "TFUEL-USD", "TWT-USD": "TWT-USD", "WAN-USD": "WAN-USD",
    "WNXM-USD": "WNXM-USD", "WRX-USD": "WRX-USD", "XEM-USD": "XEM-USD",
    "XVG-USD": "XVG-USD", "XVS-USD": "XVS-USD", "YFII-USD": "YFII-USD",
    "BTCUSDT": "BTC-USD", "ETHUSDT": "ETH-USD", "XRPUSDT": "XRP-USD",
    "ADAUSDT": "ADA-USD", "SOLUSDT": "SOL-USD", "DOGEUSDT": "DOGE-USD",
    "LTCUSDT": "LTC-USD", "LINKUSDT": "LINK-USD", "DOTUSDT": "DOT-USD",
    "AVAXUSDT": "AVAX-USD", "MATICUSDT": "MATIC-USD", "UNIUSDT": "UNI-USD",
    "ATOMUSDT": "ATOM-USD", "NEARUSDT": "NEAR-USD", "FILUSDT": "FIL-USD",
    "ETCUSDT": "ETC-USD", "ICPUSDT": "ICP-USD", "XLMUSDT": "XLM-USD",
    "HBARUSDT": "HBAR-USD", "QNTUSDT": "QNT-USD",
    "TONUSDT": "GRAM-USD", "GRAMUSDT": "GRAM-USD",
    "ARBUSDT": "ARB-USD", "OPUSDT": "OP-USD", "SUIUSDT": "SUI-USD",
    "APTUSDT": "APT-USD", "INJUSDT": "INJ-USD", "TIAUSDT": "TIA-USD",
    "SEIUSDT": "SEI-USD", "STXUSDT": "STX-USD",
    "PEPEUSDT": "PEPE-USD", "SHIBUSDT": "SHIB-USD", "WIFUSDT": "WIF-USD",
    "BONKUSDT": "BONK-USD", "FLOKIUSDT": "FLOKI-USD",
    "JUPUSDT": "JUP-USD", "PYTHUSDT": "PYTH-USD", "JTOUSDT": "JTO-USD",
    "RNDRUSDT": "RNDR-USD", "FETUSDT": "FET-USD", "GRTUSDT": "GRT-USD",
    "IMXUSDT": "IMX-USD", "LDOUSDT": "LDO-USD", "CRVUSDT": "CRV-USD",
    "SNXUSDT": "SNX-USD", "COMPUSDT": "COMP-USD", "MKRUSDT": "MKR-USD",
    "AAVEUSDT": "AAVE-USD", "SUSHIUSDT": "SUSHI-USD", "YFIUSDT": "YFI-USD",
    "BALUSDT": "BAL-USD", "KNCUSDT": "KNC-USD", "ZRXUSDT": "ZRX-USD",
    "BATUSDT": "BAT-USD", "ENJUSDT": "ENJ-USD", "MANAUSDT": "MANA-USD",
    "SANDUSDT": "SAND-USD", "AXSUSDT": "AXS-USD", "GALAUSDT": "GALA-USD",
    "CHZUSDT": "CHZ-USD", "APEUSDT": "APE-USD", "GMTUSDT": "GMT-USD",
    "LRCUSDT": "LRC-USD", "STORJUSDT": "STORJ-USD", "ANKRUSDT": "ANKR-USD",
    "CVCUSDT": "CVC-USD", "OMGUSDT": "OMG-USD", "RENUSDT": "REN-USD",
    "ZILUSDT": "ZIL-USD", "KSMUSDT": "KSM-USD", "GLMRUSDT": "GLMR-USD",
    "MOVRUSDT": "MOVR-USD", "ASTRUSDT": "ASTR-USD", "CFXUSDT": "CFX-USD",
    "MASKUSDT": "MASK-USD", "DYDXUSDT": "DYDX-USD", "GMXUSDT": "GMX-USD",
    "RPLUSDT": "RPL-USD", "BLURUSDT": "BLUR-USD", "ENSUSDT": "ENS-USD",
    "LQTYUSDT": "LQTY-USD", "PENDLEUSDT": "PENDLE-USD",
    "MAGICUSDT": "MAGIC-USD", "HIGHUSDT": "HIGH-USD", "IDUSDT": "ID-USD",
    "ARKMUSDT": "ARKM-USD", "WLDUSDT": "WLD-USD", "EDUUSDT": "EDU-USD",
    "HOOKUSDT": "HOOK-USD", "BOMEUSDT": "BOME-USD", "ETHFIUSDT": "ETHFI-USD",
    "ENAUSDT": "ENA-USD", "WUSDT": "W-USD", "OMNIUSDT": "OMNI-USD",
    "REZUSDT": "REZ-USD", "ZKUSDT": "ZK-USD", "STRKUSDT": "STRK-USD",
    "DYMUSDT": "DYM-USD", "ALTUSDT": "ALT-USD", "MANTAUSDT": "MANTA-USD",
    "PIXELUSDT": "PIXEL-USD", "PORTALUSDT": "PORTAL-USD", "AEVOUSDT": "AEVO-USD",
    "GC=F": "GC=F", "SI=F": "SI=F", "CL=F": "CL=F", "NG=F": "NG=F",
    "ZB=F": "ZB=F", "ZN=F": "ZN=F", "ZS=F": "ZS=F", "ZM=F": "ZM=F",
    "ZW=F": "ZW=F", "KE=F": "KE=F", "HG=F": "HG=F", "PL=F": "PL=F",
    "PA=F": "PA=F", "RB=F": "RB=F", "HO=F": "HO=F", "CC=F": "CC=F",
    "KC=F": "KC=F", "SB=F": "SB=F", "CT=F": "CT=F", "LH=F": "LH=F",
    "LE=F": "LE=F", "GF=F": "GF=F", "ZO=F": "ZO=F", "ZR=F": "ZR=F",
    "ZL=F": "ZL=F", "ES=F": "ES=F", "NQ=F": "NQ=F", "YM=F": "YM=F",
    "RTY=F": "RTY=F",
    "ALI=F": "ALI=F", "BZ=F": "BZ=F", "QM=F": "QM=F", "QA=F": "QA=F",
    "ZC=F": "ZC=F", "ZP=F": "ZP=F", "OJ=F": "OJ=F", "LBS=F": "LBS=F",
    "HE=F": "HE=F", "ZF=F": "ZF=F", "ZT=F": "ZT=F", "ZQ=F": "ZQ=F",
    "GE=F": "GE=F", "SR3=F": "SR3=F", "TN=F": "TN=F", "NKD=F": "NKD=F",
    "VX=F": "VX=F", "MES=F": "MES=F", "MNQ=F": "MNQ=F", "MYM=F": "MYM=F",
    "M2K=F": "M2K=F", "BTC=F": "BTC=F", "ETH=F": "ETH=F", "MBT=F": "MBT=F",
    "MET=F": "MET=F", "DX=F": "DX=F", "6E=F": "6E=F", "6J=F": "6J=F",
    "6B=F": "6B=F", "6A=F": "6A=F", "6C=F": "6C=F", "6S=F": "6S=F",
    "6N=F": "6N=F", "6M=F": "6M=F", "6Z=F": "6Z=F",
    "AD=F": "AD=F", "CD=F": "CD=F", "NE=F": "NE=F", "SS=F": "SS=F",
    "NI=F": "NI=F", "PB=F": "PB=F", "SN=F": "SN=F",
    "AAPL": "AAPL", "MSFT": "MSFT", "GOOGL": "GOOGL", "GOOG": "GOOG",
    "AMZN": "AMZN", "META": "META", "NVDA": "NVDA", "TSLA": "TSLA",
    "AVGO": "AVGO", "ORCL": "ORCL", "CRM": "CRM", "ADBE": "ADBE",
    "AMD": "AMD", "INTC": "INTC", "CSCO": "CSCO", "QCOM": "QCOM",
    "TXN": "TXN", "MU": "MU", "AMAT": "AMAT", "LRCX": "LRCX",
    "KLAC": "KLAC", "MRVL": "MRVL", "SNPS": "SNPS", "CDNS": "CDNS",
    "INTU": "INTU", "NOW": "NOW", "PANW": "PANW", "CRWD": "CRWD",
    "ZS": "ZS", "DDOG": "DDOG", "SNOW": "SNOW", "PLTR": "PLTR",
    "AI": "AI", "SMCI": "SMCI", "ARM": "ARM", "DELL": "DELL",
    "HPQ": "HPQ", "HPE": "HPE", "WDC": "WDC", "STX": "STX",
    "IBM": "IBM", "ACN": "ACN", "UBER": "UBER", "LYFT": "LYFT",
    "ABNB": "ABNB", "DASH": "DASH", "SHOP": "SHOP", "SQ": "SQ",
    "PYPL": "PYPL", "COIN": "COIN", "HOOD": "HOOD", "SOFI": "SOFI",
    "AFRM": "AFRM", "UPST": "UPST", "LC": "LC",
    "NFLX": "NFLX", "DIS": "DIS", "CMCSA": "CMCSA", "T": "T",
    "VZ": "VZ", "TMUS": "TMUS", "WBD": "WBD", "PARA": "PARA",
    "SPOT": "SPOT", "RBLX": "RBLX", "U": "U", "EA": "EA",
    "TTWO": "TTWO", "ATVI": "ATVI", "NTES": "NTES", "BIDU": "BIDU",
    "JD": "JD", "PDD": "PDD", "BABA": "BABA", "TCEHY": "TCEHY",
    "NTDOY": "NTDOY", "SONY": "SONY",
    "WMT": "WMT", "COST": "COST", "TGT": "TGT", "HD": "HD",
    "LOW": "LOW", "NKE": "NKE", "SBUX": "SBUX", "MCD": "MCD",
    "KO": "KO", "PEP": "PEP", "PG": "PG", "CL": "CL",
    "KMB": "KMB", "GIS": "GIS", "K": "K", "HSY": "HSY",
    "MDLZ": "MDLZ", "STZ": "STZ", "TAP": "TAP", "SAM": "SAM",
    "BUD": "BUD", "DEO": "DEO", "MO": "MO", "PM": "PM",
    "EL": "EL", "ULTA": "ULTA", "ROST": "ROST", "TJX": "TJX",
    "BBY": "BBY", "DG": "DG", "DLTR": "DLTR", "LULU": "LULU",
    "GPS": "GPS", "ANF": "ANF", "M": "M", "KSS": "KSS",
    "JWN": "JWN",
    "JPM": "JPM", "BAC": "BAC", "WFC": "WFC", "C": "C",
    "GS": "GS", "MS": "MS", "BLK": "BLK", "SCHW": "SCHW",
    "AXP": "AXP", "V": "V", "MA": "MA", "USB": "USB",
    "PNC": "PNC", "TFC": "TFC", "COF": "COF", "DFS": "DFS",
    "BK": "BK", "STT": "STT", "NTRS": "NTRS", "FITB": "FITB",
    "HBAN": "HBAN", "RF": "RF", "KEY": "KEY", "CFG": "CFG",
    "BRK-B": "BRK-B", "BRK-A": "BRK-A", "AIG": "AIG", "MET": "MET",
    "PRU": "PRU", "AFL": "AFL", "ALL": "ALL", "TRV": "TRV",
    "PGR": "PGR", "CB": "CB", "MMC": "MMC", "AON": "AON",
    "AJG": "AJG", "WLTW": "WLTW", "BRO": "BRO",
    "JNJ": "JNJ", "PFE": "PFE", "MRK": "MRK", "ABBV": "ABBV",
    "LLY": "LLY", "BMY": "BMY", "AMGN": "AMGN", "GILD": "GILD",
    "BIIB": "BIIB", "REGN": "REGN", "VRTX": "VRTX", "MRNA": "MRNA",
    "BNTX": "BNTX", "AZN": "AZN", "GSK": "GSK", "SNY": "SNY",
    "NVS": "NVS", "UNH": "UNH", "CVS": "CVS", "CI": "CI",
    "HUM": "HUM", "ELV": "ELV", "ANTM": "ANTM", "CNC": "CNC",
    "MOH": "MOH", "HCA": "HCA", "UHS": "UHS", "THC": "THC",
    "MCK": "MCK", "ABC": "ABC", "CAH": "CAH",
    "MDT": "MDT", "SYK": "SYK", "BSX": "BSX", "ZBH": "ZBH",
    "BDX": "BDX", "BAX": "BAX", "ISRG": "ISRG", "EW": "EW",
    "DXCM": "DXCM", "PODD": "PODD", "ILMN": "ILMN", "CRL": "CRL",
    "IQV": "IQV", "A": "A", "WAT": "WAT", "MTD": "MTD",
    "BA": "BA", "CAT": "CAT", "DE": "DE", "HON": "HON",
    "GE": "GE", "MMM": "MMM", "LMT": "LMT", "RTX": "RTX",
    "NOC": "NOC", "GD": "GD", "LHX": "LHX", "HII": "HII",
    "TDG": "TDG", "HWM": "HWM", "TXT": "TXT", "CARR": "CARR",
    "OTIS": "OTIS", "CMI": "CMI", "PCAR": "PCAR", "NAV": "NAV",
    "URI": "URI", "FAST": "FAST", "GWW": "GWW", "ITW": "ITW",
    "EMR": "EMR", "ETN": "ETN", "PH": "PH", "ROK": "ROK",
    "DOV": "DOV", "AME": "AME", "IR": "IR", "XYL": "XYL",
    "UPS": "UPS", "FDX": "FDX", "DAL": "DAL", "UAL": "UAL",
    "AAL": "AAL", "LUV": "LUV", "ALK": "ALK", "JBLU": "JBLU",
    "XOM": "XOM", "CVX": "CVX", "COP": "COP", "EOG": "EOG",
    "PXD": "PXD", "OXY": "OXY", "PSX": "PSX", "VLO": "VLO",
    "MPC": "MPC", "SLB": "SLB", "HAL": "HAL", "BKR": "BKR",
    "NOV": "NOV", "FTI": "FTI", "KMI": "KMI", "WMB": "WMB",
    "OKE": "OKE", "ET": "ET", "EPD": "EPD", "MMP": "MMP",
    "PAA": "PAA", "TRGP": "TRGP", "LNG": "LNG", "EQT": "EQT",
    "RRC": "RRC", "AR": "AR", "CNX": "CNX", "SWN": "SWN",
    "CHK": "CHK", "DVN": "DVN", "FANG": "FANG", "HES": "HES",
    "MRO": "MRO", "APA": "APA", "CTRA": "CTRA",
    "LIN": "LIN", "APD": "APD", "SHW": "SHW", "ECL": "ECL",
    "DD": "DD", "DOW": "DOW", "LYB": "LYB", "PPG": "PPG",
    "NEM": "NEM", "FCX": "FCX", "NUE": "NUE", "STLD": "STLD",
    "CLF": "CLF", "X": "X", "AA": "AA", "MP": "MP",
    "ALB": "ALB", "SQM": "SQM", "LAC": "LAC", "VALE": "VALE",
    "RIO": "RIO", "BHP": "BHP", "MT": "MT", "GOLD": "GOLD",
    "NEE": "NEE", "DUK": "DUK", "SO": "SO", "D": "D",
    "AEP": "AEP", "EXC": "EXC", "XEL": "XEL", "ED": "ED",
    "WEC": "WEC", "ES": "ES", "AWK": "AWK", "SRE": "SRE",
    "PCG": "PCG", "EIX": "EIX", "PEG": "PEG", "FE": "FE",
    "PPL": "PPL", "CMS": "CMS", "DTE": "DTE", "AEE": "AEE",
    "CNP": "CNP", "NI": "NI", "LNT": "LNT", "EVRG": "EVRG",
    "PLD": "PLD", "AMT": "AMT", "CCI": "CCI", "EQIX": "EQIX",
    "DLR": "DLR", "SPG": "SPG", "O": "O", "PSA": "PSA",
    "EXR": "EXR", "AVB": "AVB", "EQR": "EQR", "MAA": "MAA",
    "ESS": "ESS", "UDR": "UDR", "CPT": "CPT", "AIV": "AIV",
    "VTR": "VTR", "WELL": "WELL", "PEAK": "PEAK", "HST": "HST",
    "RHP": "RHP", "IRM": "IRM", "SBAC": "SBAC",
    "SPY": "SPY", "QQQ": "QQQ", "DIA": "DIA", "IWM": "IWM",
    "VTI": "VTI", "VOO": "VOO", "VEA": "VEA", "VWO": "VWO",
    "IVV": "IVV", "VTV": "VTV", "VUG": "VUG", "IWF": "IWF",
    "IWD": "IWD", "IWB": "IWB", "IWV": "IWV", "RSP": "RSP",
    "MDY": "MDY", "IJH": "IJH", "IJR": "IJR", "IJS": "IJS",
    "IJJ": "IJJ", "IJK": "IJK", "IJT": "IJT",
    "XLK": "XLK", "XLF": "XLF", "XLV": "XLV", "XLE": "XLE",
    "XLI": "XLI", "XLP": "XLP", "XLY": "XLY", "XLU": "XLU",
    "XLB": "XLB", "XLRE": "XLRE", "XLC": "XLC", "SMH": "SMH",
    "SOXX": "SOXX", "IGV": "IGV", "VGT": "VGT", "FTEC": "FTEC",
    "VHT": "VHT", "VFH": "VFH", "VIS": "VIS", "VPU": "VPU",
    "VDC": "VDC", "VCR": "VCR", "VAW": "VAW", "VNQ": "VNQ",
    "KRE": "KRE", "KBE": "KBE", "XBI": "XBI", "IBB": "IBB",
    "IHI": "IHI", "IHF": "IHF", "ITA": "ITA", "XAR": "XAR",
    "XOP": "XOP", "OIH": "OIH", "XME": "XME", "GDX": "GDX",
    "GDXJ": "GDXJ", "SIL": "SIL", "URA": "URA", "LIT": "LIT",
    "TAN": "TAN", "ICLN": "ICLN", "PBW": "PBW", "FAN": "FAN",
    "JETS": "JETS", "PEJ": "PEJ", "XRT": "XRT", "ITB": "ITB",
    "XHB": "XHB", "HACK": "HACK", "BOTZ": "BOTZ", "ROBO": "ROBO",
    "ARKK": "ARKK", "ARKG": "ARKG", "ARKW": "ARKW", "ARKF": "ARKF",
    "ARKQ": "ARKQ", "ARKX": "ARKX",
    "EFA": "EFA", "EEM": "EEM", "IEFA": "IEFA", "IEMG": "IEMG",
    "FXI": "FXI", "MCHI": "MCHI", "KWEB": "KWEB", "CQQQ": "CQQQ",
    "EWJ": "EWJ", "EWZ": "EWZ", "EWW": "EWW", "EWY": "EWY",
    "EWT": "EWT", "EWU": "EWU", "EWG": "EWG", "EWQ": "EWQ",
    "EWI": "EWI", "EWP": "EWP", "EWN": "EWN", "EWD": "EWD",
    "EWL": "EWL", "EWC": "EWC", "EWA": "EWA", "EWH": "EWH",
    "EWS": "EWS", "EWM": "EWM", "EPI": "EPI", "INDA": "INDA",
    "SMIN": "SMIN", "EPHE": "EPHE", "EZA": "EZA", "TUR": "TUR",
    "EIS": "EIS", "KSA": "KSA", "UAE": "UAE",
    "IAU": "IAU", "SLV": "SLV", "SIVR": "SIVR", "PPLT": "PPLT",
    "PALL": "PALL", "USO": "USO", "BNO": "BNO", "UNG": "UNG",
    "UNL": "UNL", "DBA": "DBA", "DBC": "DBC", "GSG": "GSG",
    "PDBC": "PDBC", "CPER": "CPER", "COPX": "COPX", "REMX": "REMX",
    "WOOD": "WOOD",
    "TLT": "TLT", "IEF": "IEF", "SHY": "SHY", "AGG": "AGG",
    "BND": "BND", "LQD": "LQD", "HYG": "HYG", "JNK": "JNK",
    "TIP": "TIP", "VTIP": "VTIP", "MUB": "MUB", "EMB": "EMB",
    "BNDX": "BNDX", "IGSB": "IGSB", "IGIB": "IGIB", "SCHO": "SCHO",
    "SCHR": "SCHR", "SCHZ": "SCHZ", "VCIT": "VCIT", "VCSH": "VCSH",
    "BSV": "BSV", "BIV": "BIV", "BLV": "BLV", "GOVT": "GOVT",
    "SPTL": "SPTL", "SPTI": "SPTI", "SPTS": "SPTS",
    "TQQQ": "TQQQ", "SQQQ": "SQQQ", "SPXL": "SPXL", "SPXS": "SPXS",
    "UPRO": "UPRO", "SPXU": "SPXU", "TNA": "TNA", "TZA": "TZA",
    "FAS": "FAS", "FAZ": "FAZ", "LABU": "LABU", "LABD": "LABD",
    "YINN": "YINN", "YANG": "YANG", "SOXL": "SOXL", "SOXS": "SOXS",
    "TECL": "TECL", "TECS": "TECS", "UDOW": "UDOW", "SDOW": "SDOW",
    "SCHD": "SCHD", "VYM": "VYM", "DVY": "DVY", "HDV": "HDV",
    "SPHD": "SPHD", "SDY": "SDY", "VIG": "VIG", "DGRO": "DGRO",
    "NOBL": "NOBL", "QUAL": "QUAL", "MTUM": "MTUM", "VLUE": "VLUE",
    "SIZE": "SIZE", "USMV": "USMV", "SPLV": "SPLV", "SPHQ": "SPHQ",
    "RPG": "RPG", "RPV": "RPV", "EQWL": "EQWL",
    "QCLN": "QCLN", "ACES": "ACES", "DRIV": "DRIV", "IDRV": "IDRV",
    "ESPO": "ESPO", "NERD": "NERD", "HERO": "HERO", "GAMR": "GAMR",
    "BITO": "BITO", "BITQ": "BITQ", "WGMI": "WGMI", "DAPP": "DAPP",
    "BLOK": "BLOK", "LEGR": "LEGR", "MOAT": "MOAT", "SCHG": "SCHG",
    "SCHV": "SCHV", "VONG": "VONG", "VONV": "VONV", "IUSG": "IUSG",
    "IUSV": "IUSV",
    "RIVN": "RIVN", "LCID": "LCID", "NIO": "NIO", "XPEV": "XPEV",
    "LI": "LI", "FSR": "FSR", "GOEV": "GOEV", "PLUG": "PLUG",
    "FCEL": "FCEL", "BLDP": "BLDP", "BE": "BE", "ENPH": "ENPH",
    "SEDG": "SEDG", "RUN": "RUN", "NOVA": "NOVA", "SPWR": "SPWR",
    "CSIQ": "CSIQ", "JKS": "JKS", "DQ": "DQ", "MAXN": "MAXN",
    "ARRY": "ARRY", "MSTR": "MSTR", "MARA": "MARA", "RIOT": "RIOT",
    "HUT": "HUT", "BITF": "BITF", "CLSK": "CLSK", "CIFR": "CIFR",
    "IREN": "IREN", "WULF": "WULF", "CORZ": "CORZ", "BTBT": "BTBT",
    "CAN": "CAN", "EBON": "EBON", "SOS": "SOS",
    "GME": "GME", "AMC": "AMC", "BB": "BB", "NOK": "NOK",
    "KOSS": "KOSS", "EXPR": "EXPR", "BBBY": "BBBY", "CVNA": "CVNA",
    "CHWY": "CHWY", "W": "W", "ETSY": "ETSY", "EBAY": "EBAY",
    "OSTK": "OSTK", "WISH": "WISH", "PTON": "PTON", "ZM": "ZM",
    "DOCU": "DOCU", "TWLO": "TWLO", "OKTA": "OKTA", "NET": "NET",
    "FSLY": "FSLY", "ESTC": "ESTC", "MDB": "MDB", "TEAM": "TEAM",
    "WORK": "WORK", "SPLK": "SPLK", "NEWR": "NEWR", "SUMO": "SUMO",
    "PD": "PD", "APPF": "APPF", "BL": "BL", "ZI": "ZI",
    "MGNI": "MGNI", "TTD": "TTD", "PUBM": "PUBM", "ROKU": "ROKU",
    "FUBO": "FUBO", "ASAN": "ASAN", "MNDY": "MNDY", "HUBS": "HUBS",
    "BILL": "BILL", "TOST": "TOST",
    "EURUSD=X": "EURUSD=X", "GBPUSD=X": "GBPUSD=X", "USDJPY=X": "USDJPY=X",
    "USDCHF=X": "USDCHF=X", "USDCAD=X": "USDCAD=X", "AUDUSD=X": "AUDUSD=X",
    "NZDUSD=X": "NZDUSD=X", "EURGBP=X": "EURGBP=X", "EURJPY=X": "EURJPY=X",
    "EURCHF=X": "EURCHF=X", "EURCAD=X": "EURCAD=X", "EURAUD=X": "EURAUD=X",
    "EURNZD=X": "EURNZD=X", "GBPJPY=X": "GBPJPY=X", "GBPCHF=X": "GBPCHF=X",
    "GBPCAD=X": "GBPCAD=X", "GBPAUD=X": "GBPAUD=X", "GBPNZD=X": "GBPNZD=X",
    "AUDJPY=X": "AUDJPY=X", "AUDCHF=X": "AUDCHF=X", "AUDCAD=X": "AUDCAD=X",
    "AUDNZD=X": "AUDNZD=X", "NZDJPY=X": "NZDJPY=X", "NZDCHF=X": "NZDCHF=X",
    "NZDCAD=X": "NZDCAD=X", "CADJPY=X": "CADJPY=X", "CADCHF=X": "CADCHF=X",
    "CHFJPY=X": "CHFJPY=X", "USDSEK=X": "USDSEK=X", "USDNOK=X": "USDNOK=X",
    "USDDKK=X": "USDDKK=X", "USDPLN=X": "USDPLN=X", "USDHUF=X": "USDHUF=X",
    "USDCZK=X": "USDCZK=X", "USDTRY=X": "USDTRY=X", "USDMXN=X": "USDMXN=X",
    "USDZAR=X": "USDZAR=X", "USDSGD=X": "USDSGD=X", "USDHKD=X": "USDHKD=X",
    "USDCNH=X": "USDCNH=X", "USDINR=X": "USDINR=X", "USDKRW=X": "USDKRW=X",
    "USDTWD=X": "USDTWD=X", "USDTHB=X": "USDTHB=X", "USDMYR=X": "USDMYR=X",
    "USDPHP=X": "USDPHP=X", "USDIDR=X": "USDIDR=X", "USDBRL=X": "USDBRL=X",
    "USDARS=X": "USDARS=X", "USDCLP=X": "USDCLP=X",
    "EURUSD": "EURUSD=X", "GBPUSD": "GBPUSD=X", "USDJPY": "USDJPY=X",
    "USDCHF": "USDCHF=X", "USDCAD": "USDCAD=X", "AUDUSD": "AUDUSD=X",
    "NZDUSD": "NZDUSD=X", "EURGBP": "EURGBP=X", "EURJPY": "EURJPY=X",
    "GBPJPY": "GBPJPY=X", "AUDJPY": "AUDJPY=X", "CADJPY": "CADJPY=X",
    "CHFJPY": "CHFJPY=X", "NZDJPY": "NZDJPY=X",
    "^GSPC": "^GSPC", "^DJI": "^DJI", "^IXIC": "^IXIC", "^RUT": "^RUT",
    "^VIX": "^VIX", "^FTSE": "^FTSE", "^GDAXI": "^GDAXI", "^FCHI": "^FCHI",
    "^STOXX50E": "^STOXX50E", "^N225": "^N225", "^HSI": "^HSI",
    "^KS11": "^KS11", "^AXJO": "^AXJO", "^BSESN": "^BSESN",
    "^BVSP": "^BVSP", "^MXX": "^MXX", "^TWII": "^TWII", "^STI": "^STI",
}

def _crypto_fallback(sym: str) -> List[str]:
    if sym.endswith("-USD"):
        base = sym[:-4]
        return [sym, f"{base}USD=X"]
    return [sym]

SYMBOL_FALLBACKS: Dict[str, List[str]] = {}

for _sym in SYMBOL_MAP:
    # FIX (USDT routing): no USDT/USDC exclusion. USDT-USD now gets
    # ["USDT-USD", "USDTUSD=X"] like BTC-USD gets ["BTC-USD", "BTCUSD=X"],
    # so the symbol-chain fallback can advance to the Yahoo ticker.
    if _sym.endswith("-USD"):
        SYMBOL_FALLBACKS[_sym] = _crypto_fallback(_sym)
    else:
        SYMBOL_FALLBACKS[_sym] = [_sym]

_LOG_BUFFER: deque = deque(maxlen=LOG_BUFFER_SIZE)

_LOG_LOCK = threading.Lock()

_TOAST_BUFFER_MAXLEN: int = TOAST_BUFFER_SIZE if TOAST_BUFFER_SIZE > 0 else 1

_TOAST_BUFFER: deque = deque(maxlen=_TOAST_BUFFER_MAXLEN)

_TOAST_LOCK = threading.Lock()

_TOAST_SEQ: int = 0

_TOAST_FIRST_AVAILABLE_SEQ: int = 0

_PUSH_DEDUP_LOCK = threading.Lock()

_PUSH_DEDUP: Dict[str, float] = {}

_ENGINE_LOCK = threading.RLock()
_REPLAYING_HISTORY = False  # module-level replay guard: suppresses toasts/pushes during history replay

_PUSH_QUEUE: "queue.Queue[Optional[Tuple[str, Dict[str, Any]]]]" = queue.Queue(maxsize=512)

_PUSH_WORKER_STARTED: bool = False

_PUSH_WORKER_LOCK = threading.Lock()

def _http_json(url, timeout=12):
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "AEI-PushOnly/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8", "ignore"))

def _kraken_pair(symbol):
    if symbol.endswith("-USD"):
        base = symbol[:-4]
        return {"BTC": "XBTUSD", "ETH": "ETHUSD"}.get(base, base + "USD")
    return symbol

def _fetch_kraken(symbol, kind, interval="1m", limit="200"):
    pair = _kraken_pair(symbol)
    if kind in ("price", "volume"):
        d = _http_json(f"https://api.kraken.com/0/public/Ticker?pair={pair}")
        res = d.get("result") or {}
        v = next(iter(res.values()), None)
        if not v: raise ValueError("kraken_no_ticker")
        c = float(v["c"][0]); vol = float(v["v"][1])
        if kind == "volume": return {"symbol": symbol, "volume": vol, "volume_24h": vol, "provider": "kraken"}
        return {"symbol": symbol, "close": c, "bid": float(v["b"][0]), "ask": float(v["a"][0]), "volume": vol, "timestamp": datetime.now().isoformat(), "provider": "kraken"}
    if kind in ("intraday", "history", "candles"):
        iv = {"1m": 1, "5m": 5, "15m": 15, "1h": 60, "4h": 240, "1d": 1440}.get(interval, 1)
        d = _http_json(f"https://api.kraken.com/0/public/OHLC?pair={pair}&interval={iv}")
        res = d.get("result") or {}
        rows = next((v for k, v in res.items() if k != "last"), [])
        bars = [{"open": float(r[1]), "high": float(r[2]), "low": float(r[3]), "close": float(r[4]), "volume": float(r[6]), "timestamp": datetime.fromtimestamp(float(r[0])).isoformat(), "provider": "kraken"} for r in rows]
        if not bars: raise ValueError("kraken_no_ohlc")
        if kind == "intraday": return {"symbol": symbol, **bars[-1], "provider": "kraken"}
        return bars[-int(limit or 200):]

def _fetch_binance(symbol, kind, interval="1m", limit="200"):
    base = symbol[:-4] if symbol.endswith("-USD") else symbol
    # FIX (USDT routing): USDTUSDT / USDCUSDT do not exist on Binance.
    # Binance lists USDTUSD / USDCUSD, so quote stablecoins in USD directly.
    # Every other base still uses <BASE>USDT (BTCUSDT, ETHUSDT, ...).
    s = base + "USD" if base in ("USDT", "USDC") else base + "USDT"
    if kind in ("price", "volume"):
        d = _http_json(f"https://api.binance.com/api/v3/ticker/24hr?symbol={s}")
        c = float(d["lastPrice"]); vol = float(d["volume"])
        if kind == "volume": return {"symbol": symbol, "volume": vol, "volume_24h": vol, "provider": "binance"}
        return {"symbol": symbol, "close": c, "bid": float(d["bidPrice"]), "ask": float(d["askPrice"]), "volume": vol, "timestamp": datetime.now().isoformat(), "provider": "binance"}
    if kind in ("intraday", "history", "candles"):
        iv = {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "1h", "4h": "4h", "1d": "1d"}.get(interval, "1m")
        rows = _http_json(f"https://api.binance.com/api/v3/klines?symbol={s}&interval={iv}&limit={min(int(limit or 200), 1000)}")
        bars = [{"open": float(r[1]), "high": float(r[2]), "low": float(r[3]), "close": float(r[4]), "volume": float(r[5]), "timestamp": datetime.fromtimestamp(float(r[0]) / 1000).isoformat(), "provider": "binance"} for r in rows]
        if not bars: raise ValueError("binance_no_klines")
        if kind == "intraday": return {"symbol": symbol, **bars[-1], "provider": "binance"}
        return bars

def _fetch_coingecko(symbol, kind, interval="1m", limit="200"):
    base = (symbol[:-4] if symbol.endswith("-USD") else symbol).lower()
    # FIX (USDT routing): CoinGecko ids are "tether" / "usd-coin", not "usdt" / "usdc".
    # Without this, CoinGecko for USDT-USD queried ids=usdt and always failed.
    gecko = {"btc": "bitcoin", "eth": "ethereum", "sol": "solana", "xrp": "ripple", "ada": "cardano", "doge": "dogecoin", "ltc": "litecoin", "link": "chainlink", "dot": "polkadot", "avax": "avalanche-2", "matic": "matic-network", "uni": "uniswap", "atom": "cosmos", "near": "near", "etc": "ethereum-classic", "xlm": "stellar", "hbar": "hedera-hashgraph", "usdt": "tether", "usdc": "usd-coin", "dai": "dai"}.get(base, base)
    if kind in ("price", "volume"):
        d = _http_json(f"https://api.coingecko.com/api/v3/simple/price?ids={gecko}&vs_currencies=usd&include_24hr_vol=true")
        e = d.get(gecko) or {}
        if "usd" not in e: raise ValueError("coingecko_no_price")
        if kind == "volume": return {"symbol": symbol, "volume": float(e.get("usd_24h_vol") or 0), "volume_24h": float(e.get("usd_24h_vol") or 0), "provider": "coingecko"}
        return {"symbol": symbol, "close": float(e["usd"]), "bid": float(e["usd"]), "ask": float(e["usd"]), "volume": float(e.get("usd_24h_vol") or 0), "timestamp": datetime.now().isoformat(), "provider": "coingecko"}
    days = "1" if kind == "intraday" else "2"
    d = _http_json(f"https://api.coingecko.com/api/v3/coins/{gecko}/market_chart?vs_currency=usd&days={days}")
    bars = [{"open": float(p[1]), "high": float(p[1]), "low": float(p[1]), "close": float(p[1]), "volume": float(v[1]) if v else 0, "timestamp": datetime.fromtimestamp(p[0] / 1000).isoformat(), "provider": "coingecko"} for p, v in zip(d.get("prices") or [], d.get("total_volumes") or [])]
    if not bars: raise ValueError("coingecko_no_prices")
    if kind == "intraday": return {"symbol": symbol, **bars[-1], "provider": "coingecko"}
    return bars[-int(limit or 200):]

def _stooq_symbol(symbol):
    # Stooq: AAPL -> aapl.us, BRK-B -> brk-b.us, GC=F -> gc.f, EURUSD=X -> eurusd (Yahoo handles FX better; Stooq tried first for equities/futures only)
    if symbol.endswith("=F"): return symbol[:-2].lower() + ".f"
    if "=" in symbol: return symbol.split("=")[0].lower()
    if symbol.startswith("^"): return symbol[1:].lower() + ".us"
    return symbol.lower() + ".us"

def _fetch_stooq(symbol, kind, interval="1m", limit="200"):
    s = _stooq_symbol(symbol)
    if kind in ("price", "volume"):
        lines = urllib.request.urlopen(urllib.request.Request(f"https://stooq.com/q/l/?s={s}&f=sd2t2ohlcv&h&e=csv", headers={"User-Agent": "AEI-PushOnly/1.0"}), timeout=12).read().decode().strip().splitlines()
        if len(lines) < 2: raise ValueError("stooq_no_quote")
        vals = lines[1].split(",")
        # s,d2,t2,o,h,l,c,v  -> indexes: 3=o 4=h 5=l 6=c 7=v
        c = float(vals[6]); vol = float(vals[7]) if len(vals) > 7 and vals[7] else 0
        if kind == "volume": return {"symbol": symbol, "volume": vol, "volume_24h": vol, "provider": "stooq"}
        return {"symbol": symbol, "close": c, "bid": c, "ask": c, "volume": vol, "timestamp": datetime.now().isoformat(), "provider": "stooq"}
    rows = urllib.request.urlopen(urllib.request.Request(f"https://stooq.com/q/d/l/?s={s}&i=d", headers={"User-Agent": "AEI-PushOnly/1.0"}), timeout=12).read().decode().strip().splitlines()
    bars = []
    for line in rows[1:]:
        p = line.split(",")
        if len(p) < 6: continue
        bars.append({"open": float(p[1]), "high": float(p[2]), "low": float(p[3]), "close": float(p[4]), "volume": float(p[5]) if p[5] else 0, "timestamp": p[0], "provider": "stooq"})
    if not bars: raise ValueError("stooq_no_history")
    if kind == "intraday": return {"symbol": symbol, **bars[-1], "provider": "stooq"}
    return bars[-int(limit or 200):]

def _fetch_yahoo(symbol, kind, interval="1m", limit="200"):
    ysym = symbol
    if kind in ("price", "volume"):
        d = _http_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}?range=1d&interval=1m")
        res = (d.get("chart") or {}).get("result") or []
        if not res: raise ValueError("yahoo_no_result")
        meta = res[0].get("meta") or {}
        c = float(meta.get("regularMarketPrice") or 0)
        if not c: raise ValueError("yahoo_no_price")
        vol = float(meta.get("regularMarketVolume") or 0)
        if kind == "volume": return {"symbol": symbol, "volume": vol, "volume_24h": vol, "provider": "yahoo"}
        return {"symbol": symbol, "close": c, "bid": c, "ask": c, "volume": vol, "timestamp": datetime.now().isoformat(), "provider": "yahoo"}
    iv = {"1m": "1m", "5m": "5m", "15m": "15m", "1h": "60m", "4h": "60m", "1d": "1d"}.get(interval, "1m")
    rng = "1d" if kind == "intraday" else "5d"
    d = _http_json(f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}?range={rng}&interval={iv}")
    res = (d.get("chart") or {}).get("result") or []
    if not res: raise ValueError("yahoo_no_result")
    q = (res[0].get("indicators") or {}).get("quote") or [{}]
    q = q[0]; ts = res[0].get("timestamp") or []
    bars = []
    for i, t in enumerate(ts):
        if q.get("close") is None or q["close"][i] is None: continue
        bars.append({"open": float(q["open"][i] or q["close"][i]), "high": float(q["high"][i] or q["close"][i]), "low": float(q["low"][i] or q["close"][i]), "close": float(q["close"][i]), "volume": float(q["volume"][i] or 0), "timestamp": datetime.fromtimestamp(t).isoformat(), "provider": "yahoo"})
    if not bars: raise ValueError("yahoo_no_bars")
    if kind == "intraday": return {"symbol": symbol, **bars[-1], "provider": "yahoo"}
    return bars[-int(limit or 200):]

def _is_crypto(symbol):
    # FIX (USDT routing): USDT-USD / USDC-USD ARE crypto. The old
    # `not startswith("USDT")` guard sent USDT-USD to Stooq/Yahoo and
    # never tried Kraken/Binance/CoinGecko. Kraken lists USDTUSD and
    # USDCUSD, so the crypto chain works for stablecoins too.
    return symbol.endswith("-USD")

def _is_futures(symbol): return symbol.endswith("=F")

def _is_fx_or_index(symbol): return symbol.endswith("=X") or symbol.startswith("^")

class FeedClient:
    """Drop-in replacement for the relay FeedClient. Same method names / shapes."""
    def __init__(self, symbol="BTC-USD"):
        self.symbol = symbol
        chain = SYMBOL_FALLBACKS.get(symbol) or [symbol]
        self._chain = list(chain); self._chain_index = 0
        self._last_update = None; self._failure_count = 0; self._fallback_count = 0
        self._last_provider = ""; self._last_volume = Decimal("0.0")
    def active_symbol(self): return self._chain[self._chain_index]
    def failure_count(self): return self._failure_count
    def last_update(self): return self._last_update
    def last_provider(self): return self._last_provider
    def last_volume(self): return self._last_volume
    def _advance_symbol_chain(self):
        if len(self._chain) <= 1: return
        self._chain_index = (self._chain_index + 1) % len(self._chain)
        self._fallback_count = 0; self._failure_count = 0
    def _rebuild_ticker(self): pass
    def _get(self, kind, **params):
        symbol = self.active_symbol(); interval = params.get("interval", "1m"); limit = params.get("limit", "200")
        if _is_crypto(symbol): fns = [_fetch_kraken, _fetch_binance, _fetch_coingecko, _fetch_yahoo]
        elif _is_futures(symbol): fns = [_fetch_stooq, _fetch_yahoo]
        # POST-AUDIT FIX: equities try Stooq first regardless of
        # SYMBOL_MAP membership. The old `symbol in SYMBOL_MAP` gate sent
        # any unlisted equity straight to Yahoo, contradicting the spec
        # ("equities: Stooq then Yahoo"). FX/index symbols (handled below
        # by the else) stay Yahoo-only; crypto/futures were handled above.
        elif not _is_fx_or_index(symbol): fns = [_fetch_stooq, _fetch_yahoo]
        else: fns = [_fetch_yahoo]
        errors = []
        for fn in fns:
            try:
                out = fn(symbol, kind, interval, limit)
                self._failure_count = 0; self._fallback_count = 0; self._last_update = datetime.now()
                if isinstance(out, dict):
                    if out.get("provider"): self._last_provider = str(out["provider"])
                    if out.get("volume") is not None:
                        try: self._last_volume = Decimal(str(out["volume"]))
                        except Exception: pass
                elif isinstance(out, list) and out:
                    if out[-1].get("provider"): self._last_provider = str(out[-1]["provider"])
                return out
            except Exception as e: errors.append(f"{fn.__name__}:{e}")
        self._failure_count += 1; self._fallback_count += 1
        if self._fallback_count >= 5: self._advance_symbol_chain()
        logger.warning(f"Direct feed failed {symbol} kind={kind}: {' | '.join(errors)}")
        return None
    def get_current_price(self):
        d = self._get("price")
        if not d or d.get("close") is None: return Decimal("0.0"), Decimal("0.0")
        try:
            c = Decimal(str(d["close"]))
            if c <= 0: return Decimal("0.0"), Decimal("0.0")
            return c, c
        except Exception: return Decimal("0.0"), Decimal("0.0")
    def get_historical_klines(self, limit="200", interval="1m"):
        d = self._get("history", interval=interval, limit=limit)
        if not isinstance(d, list): return []
        out = []
        for row in d:
            try:
                out.append({"open": Decimal(str(row["open"])), "high": Decimal(str(row["high"])), "low": Decimal(str(row["low"])), "close": Decimal(str(row["close"])), "volume": Decimal(str(row.get("volume") or 0)), "timestamp": datetime.fromisoformat(str(row["timestamp"]).replace("Z", "+00:00")).replace(tzinfo=None) if isinstance(row.get("timestamp"), str) and "T" in str(row["timestamp"]) else datetime.now(), "provider": str(row.get("provider", ""))})
            except Exception: continue
        return out
    def get_intraday(self, interval="1m"):
        d = self._get("intraday", interval=interval)
        if not d or d.get("close") is None: return {}
        try:
            c = Decimal(str(d["close"]))
            if c <= 0: return {}
            ts = d.get("timestamp"); ts = datetime.fromisoformat(str(ts).replace("Z", "+00:00")).replace(tzinfo=None) if isinstance(ts, str) and "T" in str(ts) else datetime.now()
            vol = Decimal(str(d.get("volume") or 0)); self._last_volume = vol
            return {"open": Decimal(str(d["open"])), "high": Decimal(str(d["high"])), "low": Decimal(str(d["low"])), "close": c, "volume": vol, "timestamp": ts, "provider": str(d.get("provider", ""))}
        except Exception as e: logger.warning(f"Failed to parse intraday: {e}"); return {}
    def get_volume(self):
        d = self._get("volume")
        if not isinstance(d, dict): return {}
        return {"volume": Decimal(str(d.get("volume") or 0)), "volume_24h": Decimal(str(d.get("volume_24h") or 0)), "provider": str(d.get("provider", ""))}
    def get_info(self): return {"name": self.active_symbol(), "currency": "USD"}
    def probe(self):
        d = self._get("price")
        return {"active_symbol": self.active_symbol(), "primary_symbol": self.symbol, "chain": list(self._chain), "empty": (d is None or d.get("close") is None), "failure_count": self._failure_count, "provider": self._last_provider, "last_volume": str(self._last_volume), "relay": None}

# (logging setup moved to after _RingHandler definition - see below)


INDICATOR_NAMES = [
    "ADX", "Stochastic", "RVI", "AC", "Force", "OBV", "AD",
    "MFI", "Momentum", "DeMarker", "WPR", "CCI", "RSI"
]

INDICATOR_NAMES_CS = [
    "𝒜[0]", "𝒜[1]", "𝒜[2]", "𝒜[3]", "𝒜[4]", "𝒜[5]", "𝒜[6]",
    "𝒜[7]", "𝒜[8]", "𝒜[9]", "𝒜[10]", "𝒜[11]", "𝒜[12]",
]

def _push_dedup_key(kind: str, payload: Dict[str, Any]) -> str:
    if kind == "signal":
        return "signal:%s:%s:%s" % (payload.get("type"), payload.get("h"), payload.get("tick"))
    if kind == "execution":
        return "execution:%s:%s:%s:%s" % (payload.get("event"), payload.get("side"), payload.get("ticket"), payload.get("tick"))
    if kind == "fvg":
        return "fvg:%s:%s:%s" % (payload.get("action"), payload.get("type"), payload.get("idx"))
    if kind == "alert":
        # C-A2: alert sub-kind keys the dedup. A Sin. at tick N and a
        # Sine. at tick N are distinct logical events (different branch
        # of the edge-case resolution), so the sub-kind is part of the key.
        return "alert:%s:%s:%s:%s" % (payload.get("sub"), payload.get("price"), payload.get("h"), payload.get("tick"))
    return kind + ":" + str(payload.get("tick", ""))

def _push_dedup_allow(key: str) -> bool:
    now = time.monotonic() * 1000.0
    with _PUSH_DEDUP_LOCK:
        last = _PUSH_DEDUP.get(key)
        if last is not None and (now - last) < PUSH_DEDUP_WINDOW_MS:
            return False
        _PUSH_DEDUP[key] = now
        cutoff = now - 60000.0
        for k in list(_PUSH_DEDUP.keys()):
            if _PUSH_DEDUP[k] < cutoff:
                del _PUSH_DEDUP[k]
    return True

class _RingHandler(logging.Handler):
    def emit(self, record):
        try:
            msg = self.format(record)
            with _LOG_LOCK:
                _LOG_BUFFER.append({
                    "ts": datetime.fromtimestamp(record.created).isoformat(),
                    "level": record.levelname.lower(),
                    "msg": msg,
                })
        except Exception:
            pass

logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)
_ring_handler = _RingHandler()
logger.addHandler(_ring_handler)
# FIX (audit P0): the old code attached ONLY the ring handler and set
# propagate=False, so basicConfig's console handler was unreachable
# and every logger.info/error went nowhere. Attach an explicit console
# handler to this logger so `python3 main.py` always prints.
_console_handler = logging.StreamHandler(sys.stdout)
_console_handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
# UPDATED (console-disconnect fix):
# - LOG_LEVEL env controls console verbosity (default INFO, set LOG_LEVEL=WARNING to silence INFO).
# - During history replay (_REPLAYING_HISTORY=True, 200 bars) the dispatch
#   sub-blocks + _on_goe/_on_toe emit INFO on every tick -> thousands of
#   lines in seconds, which floods Cloud Shell / preview terminals.
#   Suppress INFO on the CONSOLE handler only during replay; WARNING+ still
#   shows, and the ring handler (dashboard /log) still keeps every record.
#   No trading / signal logic changed - this is output-only.
_LOG_LEVELS = {"DEBUG": logging.DEBUG, "INFO": logging.INFO, "WARNING": logging.WARNING, "ERROR": logging.ERROR, "CRITICAL": logging.CRITICAL}
_console_handler.setLevel(_LOG_LEVELS.get(str(os.getenv("LOG_LEVEL", "INFO")).strip().upper(), logging.INFO))
class _ReplaySuppressFilter(logging.Filter):
    def filter(self, record):
        try:
            if _REPLAYING_HISTORY and record.levelno < logging.WARNING:
                return False
        except Exception:
            pass
        return True
_console_handler.addFilter(_ReplaySuppressFilter())
logger.addHandler(_console_handler)
logger.setLevel(logging.INFO)
logger.propagate = False

def _format_push_message(kind: str, payload: Dict[str, Any]) -> Optional[str]:
    if kind == "signal" and not PUSH_ON_SIGNAL:
        return None
    if kind == "execution" and not PUSH_ON_EXECUTION:
        return None
    if kind == "fvg" and not PUSH_ON_FVG:
        return None
    if kind == "close" and not PUSH_ON_CLOSE:
        return None
    # C-A2: alerts are signal-class events (they fire on the same signal
    # path as the Long/Short Alerts in the FF's OnTick), so they reuse
    # the PUSH_ON_SIGNAL gate. Sin/Sine are NOT emitted in Fixed B
    # (see the AUDIT DECISION note on _ALERT_CS_MAP).
    if kind == "alert" and not PUSH_ON_SIGNAL:
        return None
    if kind == "signal":
        direction = payload.get("type", "NEUTRAL")
        arrow = "📈" if direction == "BUY" else ("📉" if direction == "SELL" else "⚪")
        dir_cs = _cs(direction)
        return (
            f"🎯 *ÆEA 𝒮_signal* {arrow}\n"
            f"*Type:* {_md_escape(dir_cs)}\n"
            f"*Price:* `{_md_escape(payload.get('price'))}`\n"
            f"*m/n:* {_md_escape(payload.get('m'))}/{_md_escape(payload.get('n'))} @ h={_md_escape(payload.get('h'))}\n"
            f"*ℛ_regime:* {_md_escape(payload.get('regime', '—'))}\n"
            f"*Tick:* {_md_escape(payload.get('tick', '—'))}\n"
            f"*Execution:* SIMULATED - no broker, no real fill\n"
            f"💎 Natalia Tanyatia"
        )
    if kind == "execution":
        event = payload.get("event", "EXEC")
        emoji_map = {
            "Bull": "🐂", "Bear": "🐻", "Whisky": "🥃", "Wine": "🍷",
            "Watter": "💧", "Blood": "🩸", "Hawk": "🦅", "Dove": "🕊️",
            "Diamond": "🔷", "Ruby": "🔻", "Top": "▲", "Bott": "▼",
            "A": "🅰️", "B": "🅱️", "ManualOrder": "📝", "ManualClose": "✂️",
            "ManualOpen": "➕", "Pending": "⏳",
        }
        emoji = emoji_map.get(event, "⚡")
        cs_event = _cs_exec(event)
        side = payload.get("side", "NONE")
        ticket = payload.get("ticket", -1)
        ticket_str = f"#{ticket}" if ticket != -1 else "—"
        reason = payload.get("reason", "")
        reason_str = f"\n*Reason:* {_md_escape(reason)}" if reason else ""
        return (
            f"{emoji} *ÆEA ℰ_exec: {_md_escape(cs_event)}*\n"
            f"*Side:* {_md_escape(_cs(side))}\n"
            f"*Ticket:* {_md_escape(ticket_str)}\n"
            f"*Price:* `{_md_escape(payload.get('price'))}`\n"
            f"*Tick:* {_md_escape(payload.get('tick', '—'))}{reason_str}\n"
            f"*Execution:* SIMULATED - no broker, no real fill\n"
            f"💎 Natalia Tanyatia"
        )
    if kind == "fvg":
        action = payload.get("action", "commit")
        fvg_type = payload.get("type", "top")
        arrow = "▲" if fvg_type == "top" else "▼"
        return (
            f"📐 *ÆEA ℱ_VG {_md_escape(action.upper())}*\n"
            f"*Type:* {arrow} {_md_escape(fvg_type)}\n"
            f"*Price:* `{_md_escape(payload.get('price'))}`\n"
            f"*Idx:* {_md_escape(payload.get('idx', '—'))}\n"
            f"*Execution:* SIMULATED\n"
            f"💎 Natalia Tanyatia"
        )
    if kind == "close":
        # AUDIT FIX 3: this branch did not exist. The gate above
        # (PUSH_ON_CLOSE) ran, but the formatter then fell through to
        # `return None`, so a close toast could never produce a push.
        # Producer is the manual close_order() below — the single
        # user-initiated close event. Engine _A()/_B() closes keep
        # their execution toasts (A/B events) and do NOT also emit
        # a close toast for the same close.
        ticket = payload.get("ticket", -1)
        ticket_str = f"#{ticket}" if ticket != -1 else "all"
        closed = payload.get("closed", [])
        closed_str = ", ".join(f"#{t}" for t in closed) if closed else "—"
        return (
            f"✂️ *ÆEA Close*\n"
            f"*Ticket:* {_md_escape(ticket_str)}\n"
            f"*Closed:* {_md_escape(closed_str)}\n"
            f"*Price:* `{_md_escape(payload.get('price'))}`\n"
            f"*Tick:* {_md_escape(payload.get('tick', '—'))}\n"
            f"*Execution:* SIMULATED - no broker, no real fill\n"
            f"💎 Natalia Tanyatia"
        )
    if kind == "alert":
        sub = payload.get("sub", "alert")
        cs_sub = _cs_alert(sub)
        emoji = "🔵" if sub == "long" else ("🔴" if sub == "short" else "🎯")
        body_lines = []
        body_lines.append(f"*Kind:* {_md_escape(cs_sub)}")
        if payload.get("price") is not None:
            body_lines.append(f"*Price:* `{_md_escape(payload.get('price'))}`")
        if sub in ("sin", "sine"):
            body_lines.append(f"*O:* {_md_escape(payload.get('O', payload.get('o', '—')))}")
            body_lines.append(f"*𝒞:* {_md_escape(_cs(payload.get('C')))}")
            body_lines.append(f"*𝒸:* {_md_escape(_cs(payload.get('c')))}")
        body_lines.append(f"*Tick:* {_md_escape(payload.get('tick', '—'))}")
        return (
            f"{emoji} *ÆEA {_md_escape(cs_sub)}*\n"
            + "\n".join(body_lines)
            + "\n*Execution:* SIMULATED\n💎 Natalia Tanyatia"
        )
    return None

def _send_via_bot_api(text: str) -> bool:
    """Telegram send. One POST to Bot API sendMessage. Inbound is separate: getUpdates polling."""
    if _REPLAYING_HISTORY:
        return False
    token = _ACTIVE_TOKEN or TELEGRAM_BOT_TOKEN_ENV
    chat = _ACTIVE_CHAT or TELEGRAM_CHAT_ID_ENV
    if not token or not chat:
        logger.warning("📲 Push skipped: TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID not set")
        return False
    # Retry the whole send on transient network/timeout failures. The old
    # code returned False on the first non-parse exception, so one
    # transient timeout made /help and /symbol look unresponsive.
    for attempt in range(3):
        for payload in ({"chat_id": chat, "text": text, "parse_mode": "Markdown", "disable_web_page_preview": True},
                        {"chat_id": chat, "text": text, "disable_web_page_preview": True}):
            try:
                req = urllib.request.Request("https://api.telegram.org/bot" + token + "/sendMessage",
                    data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=15) as r:
                    body = json.loads(r.read().decode())
                    if body.get("ok"): return True
                    logger.warning(f"📲 Telegram API error: {body}")
                    if "parse" not in str(body).lower() and "can't parse" not in str(body).lower(): return False
            except Exception as e:
                logger.warning(f"📲 Telegram send failed (attempt {attempt+1}): {e}")
                # Parse errors fall through to the plain-text payload.
                # Any other exception retries the whole send below.
                if "parse" in str(e).lower():
                    continue
                break
        if attempt < 2:
            try:
                import time as _time
                _time.sleep(0.5 * (attempt + 1))
            except Exception:
                pass
    return False

def _telegram_push(kind: str, payload) -> None:
    key = _push_dedup_key(kind, payload)
    if not _push_dedup_allow(key): return
    msg = _format_push_message(kind, payload)
    if msg is None: return
    if _send_via_bot_api(msg):
        logger.info(f"📲 Push sent ({kind}) to TELEGRAM_CHAT_ID")
    else:
        logger.warning(f"📲 Push failed ({kind})")

def _push_worker_loop() -> None:
    while True:
        item = _PUSH_QUEUE.get()
        try:
            if item is None:
                break
            kind, payload = item
            _telegram_push(kind, payload)
        except Exception as e:
            logger.warning(f"📲 Push worker error: {e}")
        finally:
            try:
                _PUSH_QUEUE.task_done()
            except Exception:
                pass

def _ensure_push_worker() -> None:
    global _PUSH_WORKER_STARTED
    if _PUSH_WORKER_STARTED:
        return
    with _PUSH_WORKER_LOCK:
        if _PUSH_WORKER_STARTED:
            return
        t = threading.Thread(target=_push_worker_loop, name="aei-push-worker", daemon=True)
        t.start()
        _PUSH_WORKER_STARTED = True

def _emit_toast(kind: str, payload: Dict[str, Any]) -> int:
    global _TOAST_SEQ, _TOAST_FIRST_AVAILABLE_SEQ, _TOAST_BUFFER
    if _REPLAYING_HISTORY:
        return 0
    with _TOAST_LOCK:
        maxlen = _TOAST_BUFFER.maxlen
        if maxlen is None or maxlen <= 0:
            _TOAST_BUFFER = deque(maxlen=1)
        was_full = (len(_TOAST_BUFFER) >= _TOAST_BUFFER.maxlen)
        _TOAST_SEQ += 1
        seq = _TOAST_SEQ
        entry = dict(payload)
        entry["kind"] = kind
        entry["seq"] = seq
        if "ts" not in entry:
            entry["ts"] = datetime.now().isoformat()
        _TOAST_BUFFER.append(entry)
        if was_full and len(_TOAST_BUFFER) > 0:
            _TOAST_FIRST_AVAILABLE_SEQ = _TOAST_BUFFER[0].get("seq", _TOAST_SEQ)
        elif _TOAST_FIRST_AVAILABLE_SEQ == 0 and len(_TOAST_BUFFER) > 0:
            _TOAST_FIRST_AVAILABLE_SEQ = _TOAST_BUFFER[0].get("seq", seq)
    try:
        _ensure_push_worker()
        try:
            _PUSH_QUEUE.put_nowait((kind, entry))
        except queue.Full:
            dropped = False
            try:
                _PUSH_QUEUE.get_nowait()
                _PUSH_QUEUE.task_done()
                dropped = True
            except Exception:
                pass
            try:
                _PUSH_QUEUE.put_nowait((kind, entry))
            except Exception as e:
                logger.warning(f"📲 Push queue full; dropped toast kind={kind} seq={seq} (evicted_oldest={dropped}): {e}")
    except Exception as e:
        logger.warning(f"📲 Push dispatch failed: {e}")
    return seq

def _emit_alert(sub: str, payload: Dict[str, Any]) -> int:
    body = dict(payload)
    body["sub"] = sub
    return _emit_toast("alert", body)

@dataclass
class PriceData:
    bid: Decimal = Decimal('0.0')
    ask: Decimal = Decimal('0.0')
    close: Decimal = Decimal('0.0')
    open: Decimal = Decimal('0.0')
    high: Decimal = Decimal('0.0')
    low: Decimal = Decimal('0.0')
    volume: Decimal = Decimal('0.0')
    timestamp: datetime = field(default_factory=datetime.now)
    provider: str = ""

    @property
    def spread(self) -> Decimal:
        return self.ask - self.bid

# B-fixed: dead IndicatorState dataclass removed (defined, never instantiated).
# The operative matrices are AEI_CoreState.iA/cA/kA/lA; see the null contract
# on get_indicator_series / _iA_at.

@dataclass
class Order:
    ticket: int
    side: str
    entry: Decimal
    sl: Decimal = Decimal('0.0')
    tp: Decimal = Decimal('0.0')
    lot: Decimal = Decimal('0.01')
    opened_at: datetime = field(default_factory=datetime.now)
    closed_at: Optional[datetime] = None
    close_price: Optional[Decimal] = None

    def pnl(self, current_price: Decimal) -> Decimal:
        if self.side == 'BUY':
            return (current_price - self.entry) * self.lot * Decimal('100000')
        else:
            return (self.entry - current_price) * self.lot * Decimal('100000')

@dataclass
class AEI_CoreState:
    KC: bool = True
    invert: bool = True
    tag: int = -1
    prime: int = -1
    dime: int = -1
    mem: int = -1
    tick: int = 0
    y: int = Y_START
    signal: Decimal = Decimal('0.0')
    signature: bool = False
    tick_tock: bool = False
    FG: bool = False
    GF: bool = False
    Buy: int = -1
    Sell: int = -1
    A: bool = True
    B: bool = True
    a: bool = True
    b: bool = True
    ab: bool = False
    ba: bool = True
    u: bool = False
    v: bool = False
    lOrder_id: int = -1
    kOrder_id: int = -1
    D: Decimal = Decimal('0.0')
    E: Decimal = Decimal('0.0')
    p: Decimal = Decimal('0.0')
    q: Decimal = Decimal('0.0')
    K: bool = False
    C: bool = True
    c: bool = True
    iC: bool = True
    jC: bool = True
    Cc: bool = True
    cC: bool = True
    safety: bool = False
    Z: int = Y_START + 1
    z: int = Y_START + 1
    O: int = Y_START + 1
    o: int = Y_START + 1
    r: int = 0
    W: int = Y_START + 1
    w: int = Y_START + 1
    I: int = 0
    iI: int = 0
    J: int = 0
    iJ: int = 0
    ij: int = 0
    h: int = 0
    iZ: int = Y_START + 1
    iz: int = Y_START + 1
    iW: int = Y_START + 1
    iw: int = Y_START + 1
    iO: int = Y_START + 1
    io: int = Y_START + 1
    ir: int = 0
    count: int = 0
    toll: int = 0
    tally: str = "   "
    m: int = 0
    n: int = 0
    authoritative_m: int = 0
    authoritative_n: int = 0
    authoritative_h: int = -1
    m_now: int = 0
    n_now: int = 0
    lPass: Decimal = Decimal('0.0')
    ilPass: Decimal = Decimal('0.0')
    kPass: Decimal = Decimal('0.0')
    ikPass: Decimal = Decimal('0.0')
    Premium: List[Decimal] = field(default_factory=lambda: [Decimal('0.0')] * (X_PERIOD - Y_START))
    Discount: List[Decimal] = field(default_factory=lambda: [Decimal('0.0')] * (X_PERIOD - Y_START))
    HH: List[Decimal] = field(default_factory=lambda: [Decimal('0.0')] * (X_PERIOD - Y_START))
    LL: List[Decimal] = field(default_factory=lambda: [Decimal('0.0')] * (X_PERIOD - Y_START))
    k: List[bool] = field(default_factory=lambda: [False] * (X_PERIOD - Y_START))
    l: List[bool] = field(default_factory=lambda: [False] * (X_PERIOD - Y_START))
    U: List[bool] = field(default_factory=list)
    R: bool = True
    Regime: List[str] = field(default_factory=lambda: ["sRange"] * (X_PERIOD - Y_START))
    iA: List[List[Decimal]] = field(default_factory=lambda: [[Decimal('50.0')] * (X_PERIOD - Y_START) for _ in range(13)])
    cA: List[List[Decimal]] = field(default_factory=lambda: [[Decimal('50.0')] * (X_PERIOD - Y_START) for _ in range(13)])
    kA: List[List[Decimal]] = field(default_factory=lambda: [[Decimal('50.0')] * (X_PERIOD - Y_START) for _ in range(13)])
    lA: List[List[Decimal]] = field(default_factory=lambda: [[Decimal('50.0')] * (X_PERIOD - Y_START) for _ in range(13)])
    IHKk: List[Decimal] = field(default_factory=list)
    IHKt: List[Decimal] = field(default_factory=list)
    RSI: List[Decimal] = field(default_factory=list)
    CCI: List[Decimal] = field(default_factory=list)
    MOM: List[Decimal] = field(default_factory=list)
    AD: List[Decimal] = field(default_factory=list)
    OBV: List[Decimal] = field(default_factory=list)
    Force: List[Decimal] = field(default_factory=list)
    MFI: List[Decimal] = field(default_factory=list)
    DeM: List[Decimal] = field(default_factory=list)
    RVIm: List[Decimal] = field(default_factory=list)
    AC: List[Decimal] = field(default_factory=list)
    StdDev: List[Decimal] = field(default_factory=list)
    ATR: List[Decimal] = field(default_factory=list)
    ADX: List[Decimal] = field(default_factory=list)
    Suply: Decimal = Decimal('0.0')
    iSuply: Decimal = Decimal('0.0')
    Demand: Decimal = Decimal('0.0')
    iDemand: Decimal = Decimal('0.0')
    Sale: Decimal = Decimal('0.0')
    iSale: Decimal = Decimal('0.0')
    Stock: Decimal = Decimal('0.0')
    iStock: Decimal = Decimal('0.0')
    iStdDev: Decimal = Decimal('50.0')
    iATR: Decimal = Decimal('50.0')
    iIHKk: Decimal = Decimal('50.0')
    iIHKt: Decimal = Decimal('50.0')
    FVG: int = -1
    BL: List[Decimal] = field(default_factory=list)
    BL_type: List[str] = field(default_factory=list)
    bottomLine: str = "   "
    bL: str = "   "
    S: int = X_PERIOD
    T: int = X_PERIOD
    X_scan: int = Y_START
    Y_scan: int = Y_START
    t: Optional[datetime] = None
    iopen: Decimal = Decimal('0.0')
    iPrice: Decimal = Decimal('0.0')
    iH: Decimal = Decimal('0.0')
    iL: Decimal = Decimal('0.0')
    price: Decimal = Decimal('0.0')
    Price: Decimal = Decimal('0.0')
    open: Decimal = Decimal('0.0')
    chat_id: Optional[int] = None

    trailing_stop_active: bool = False
    trailing_stop_price: Decimal = Decimal('0.0')
    trailing_take_profit: Decimal = Decimal('0.0')
    on_track_runs: int = 0
    on_stand_runs: int = 0
    has_open_long: bool = False
    has_open_short: bool = False
    trailing_stop_entry: Decimal = Decimal('0.0')
    trailing_stop_side: str = ""

    last_kronecker_m: int = 0
    last_kronecker_n: int = 0
    last_kronecker_h: int = -1
    fvg_anchor_map: Dict[int, Dict[str, Any]] = field(default_factory=dict)
    _raw_price_missing: bool = False

    signal_history: List[Dict[str, Any]] = field(default_factory=list)
    max_signal_history: int = 100
    last_signal_at: Optional[str] = None
    bar_close_count: int = 0

    execution_fired: bool = False

    projection_path: List[Dict[str, Any]] = field(default_factory=list)
    projection_meta: Dict[str, Any] = field(default_factory=dict)
    projection_computed_at: Optional[str] = None
    projection_trigger: str = ""

    last_provider: str = ""
    last_volume: Decimal = Decimal('0.0')

    last_inbound_message_id: Optional[int] = None

def sma(data: List[Decimal], period: int) -> Decimal:
    if len(data) < period or period <= 0:
        return Decimal('0.0')
    total = sum(data[-period:], Decimal('0.0'))
    return total / Decimal(period)

def ema(data: List[Decimal], period: int) -> Decimal:
    if len(data) < period or period <= 0:
        return sma(data, period)
    alpha = Decimal('2.0') / (Decimal(period) + Decimal('1.0'))
    if len(data) > 1:
        return alpha * data[-1] + (Decimal('1.0') - alpha) * ema(data[:-1], period)
    return data[-1]

def rsi(data: List[Decimal], period: int = 14) -> Decimal:
    if len(data) < period + 1 or period <= 0:
        return Decimal('50.0')
    gains = Decimal('0.0')
    losses = Decimal('0.0')
    for i in range(period):
        diff = data[i + 1] - data[i]
        if diff >= Decimal('0.0'):
            gains += diff
        else:
            losses -= diff
    avg_gain = gains / Decimal(period)
    avg_loss = losses / Decimal(period)
    for i in range(period + 1, len(data)):
        diff = data[i] - data[i - 1]
        gain = diff if diff > Decimal('0.0') else Decimal('0.0')
        loss = -diff if diff < Decimal('0.0') else Decimal('0.0')
        avg_gain = (avg_gain * Decimal(period - 1) + gain) / Decimal(period)
        avg_loss = (avg_loss * Decimal(period - 1) + loss) / Decimal(period)
    if avg_loss == Decimal('0.0'):
        return Decimal('100.0')
    rs = avg_gain / avg_loss
    return Decimal('100.0') - (Decimal('100.0') / (Decimal('1.0') + rs))

def stochastic(high, low, close, k_period=14, d_period=3, slowing=1):
    if slowing < 1:
        slowing = 1
    if len(close) < k_period + slowing - 1 or k_period <= 0:
        return Decimal('50.0'), Decimal('50.0')
    raw_k_series = []
    for i in range(slowing):
        if len(close) < k_period + i:
            continue
        h_i = max(high[-(k_period + i):-i]) if i > 0 else max(high[-k_period:])
        l_i = min(low[-(k_period + i):-i]) if i > 0 else min(low[-k_period:])
        r_i = h_i - l_i
        if r_i == Decimal('0.0'):
            raw_k_series.append(Decimal('50.0'))
        else:
            c_i = close[-1 - i]
            raw_k_series.append(Decimal('100.0') * (c_i - l_i) / r_i)
    if not raw_k_series:
        return Decimal('50.0'), Decimal('50.0')
    fast_k = sum(raw_k_series) / Decimal(len(raw_k_series))
    d_series = []
    for i in range(d_period):
        if i == 0:
            d_series.append(fast_k)
        else:
            if len(close) < k_period + slowing - 1 + i:
                d_series.append(fast_k)
                continue
            raw_k_i = []
            for j in range(slowing):
                idx = -1 - i - j
                if abs(idx) > len(close) - k_period:
                    continue
                h_i = max(high[idx - k_period + 1:idx + 1]) if idx < -1 else max(high[-k_period:])
                l_i = min(low[idx - k_period + 1:idx + 1]) if idx < -1 else min(low[-k_period:])
                r_i = h_i - l_i
                if r_i == Decimal('0.0'):
                    raw_k_i.append(Decimal('50.0'))
                else:
                    raw_k_i.append(Decimal('100.0') * (close[idx] - l_i) / r_i)
            if raw_k_i:
                d_series.append(sum(raw_k_i) / Decimal(len(raw_k_i)))
            else:
                d_series.append(fast_k)
    d = sum(d_series) / Decimal(len(d_series)) if d_series else fast_k
    return fast_k, d

def bollinger_bands(close, period=20, dev=Decimal('2.0')):
    if len(close) < period or period <= 0:
        return Decimal('0.0'), Decimal('0.0'), Decimal('0.0')
    mid = sma(close, period)
    variance = sum((x - mid) ** 2 for x in close[-period:]) / Decimal(period)
    std = variance.sqrt() if variance > Decimal('0.0') else Decimal('0.0')
    upper = mid + dev * std
    lower = mid - dev * std
    return upper, mid, lower

def true_range(high, low, close, i):
    if i + 1 >= len(close):
        return high[i] - low[i]
    tr1 = high[i] - low[i]
    tr2 = abs(high[i] - close[i + 1])
    tr3 = abs(low[i] - close[i + 1])
    return max(tr1, tr2, tr3)

def atr(high, low, close, period=14):
    if len(close) < period + 1 or period <= 0:
        return Decimal('0.0')
    trs = []
    for i in range(period):
        trs.append(true_range(high, low, close, i))
    return sum(trs) / Decimal(period)

def stddev(data, period):
    if len(data) < period or period <= 0:
        return Decimal('0.0')
    mean = sum(data[-period:]) / Decimal(period)
    variance = sum((x - mean) ** 2 for x in data[-period:]) / Decimal(period)
    return variance.sqrt() if variance > Decimal('0.0') else Decimal('0.0')

def ichimoku(high, low, close, t_period: int, k_period: int, j_period: int):
    if len(close) < j_period or j_period <= 0 or k_period <= 0 or t_period <= 0:
        return {"tenkan": Decimal('50.0'), "kijun": Decimal('50.0'),
                "senkou_a": Decimal('50.0'), "senkou_b": Decimal('50.0')}
    tenkan = (max(high[-t_period:]) + min(low[-t_period:])) / Decimal('2.0')
    kijun = (max(high[-k_period:]) + min(low[-k_period:])) / Decimal('2.0')
    senkou_a = (tenkan + kijun) / Decimal('2.0')
    senkou_b = (max(high[-j_period:]) + min(low[-j_period:])) / Decimal('2.0')
    return {"tenkan": tenkan, "kijun": kijun, "senkou_a": senkou_a, "senkou_b": senkou_b}

def to_decimal(value):
    try:
        if isinstance(value, Decimal):
            return value
        return Decimal(str(value))
    except Exception:
        return Decimal('0.0')

def symbol_point(symbol: str) -> Decimal:
    digits = _symbol_digits(symbol)
    return Decimal(10) ** Decimal(-digits)

def _symbol_digits(symbol: str) -> int:
    try:
        import MetaTrader5 as _mt5  # type: ignore
        info = _mt5.symbol_info(symbol)
        if info is not None and hasattr(info, "digits"):
            return int(info.digits)
    except Exception:
        pass
    if symbol in SYMBOL_DIGITS:
        return SYMBOL_DIGITS[symbol]
    for canonical, chain in SYMBOL_FALLBACKS.items():
        if symbol in chain:
            return SYMBOL_DIGITS.get(canonical, SYMBOL_DIGITS_DEFAULT)
    return SYMBOL_DIGITS_DEFAULT

# ============================================================================

class AEEA_Engine:
    def __init__(self):
        self.state = AEI_CoreState()
        self.price_history: List[PriceData] = []
        self.ohlcv_history: List[Dict[str, Any]] = []
        self.feed = FeedClient(SYMBOL)
        self._last_price_update: Optional[datetime] = None
        self._bar_open: bool = True
        self._bar_index: int = 0
        self._running: bool = False
        self.chat_id: Optional[int] = None
        self._last_signal_time: Optional[datetime] = None
        self._initialization_attempted: bool = False
        self._tick_log_counter: int = 0
        self._price_update_counter: int = 0
        self._last_feed_warn: Optional[datetime] = None
        self._consecutive_zero_prices: int = 0
        self._indicator_populate_count: int = 0
        self._imbalance_fire_count: int = 0
        self._active_trailing_stop: Decimal = Decimal('0.0')
        self._active_trailing_tp: Decimal = Decimal('0.0')
        self._last_kronecker_bar: int = -1
        self._sSL: Decimal = Decimal('0.0')
        self._bSL: Decimal = Decimal('0.0')
        self._sTP: Decimal = Decimal('0.0')
        self._bTP: Decimal = Decimal('0.0')
        self._point_size: Decimal = symbol_point(SYMBOL)
        self._com_price_frozen: Decimal = COMMISSION * (self._point_size if self._point_size > Decimal('0.0') else Decimal('0.00001'))
        self.orders: List[Order] = []
        self._next_ticket: int = 1
        # B-fixed: dead alert-delivery flag deleted (was True, never toggled).
        # Computed-column tracking for the indicator null contract (B-fixed §5.3):
        # _normalize() adds each column it actually computes; columns never
        # visited stay uncomputed and read as None via _iA_at /
        # get_indicator_series, never as a placeholder 50.0.
        self._iA_computed_cols: set = set()
        self._last_telegram_toast_seq: int = 0
        self._last_dispatch_event: str = ""
        self._last_comment_line: str = ""
        self._replaying_history: bool = False
        self._replay_saw_gf: bool = False

    def _com_price(self) -> Decimal:
        # D-11: the FF computes `com = Commssion * Point` once at OnInit
        # and reuses the frozen value for the entire session. The port's
        # dynamic _com_price() is preserved for the probe/diagnostic path
        # (informational only). The signal-trigger and _S() paths use
        # self._com_price_frozen, which is set at init and re-frozen on
        # settings apply and on symbol change.
        point = self._point_size if self._point_size > Decimal('0.0') else Decimal('0.00001')
        return COMMISSION * point

    def OnInit(self) -> None:
        logger.info("⚡ OnInit(): EA engine lifecycle beginning")
        self.OnReInit()
        logger.info("🟢 OnInit(): state reset to baseline")
        try:
            self._project_arc_length(trigger="init")
        except Exception as e:
            logger.warning(f"Initial projection seed failed: {e}")

    def OnReInit(self) -> None:
        with _ENGINE_LOCK:
            self._OnReInit_locked()

    def _OnReInit_locked(self) -> None:
        st = self.state
        saved_ohlcv = self.ohlcv_history.copy()
        saved_price = st.price
        saved_Price = st.Price
        saved_iH = st.iH
        saved_iL = st.iL
        saved_tick = st.tick
        saved_on_track = st.on_track_runs
        saved_on_stand = st.on_stand_runs
        saved_signal_history = list(st.signal_history)
        saved_chat_id = None
        saved_comment = self._last_comment_line
        saved_provider = st.last_provider
        saved_volume = st.last_volume
        saved_inbound_msg = st.last_inbound_message_id

        st.KC = st.invert
        size = X_PERIOD - Y_START
        for i in range(13):
            st.cA[i] = [Decimal('0.0')] * size
            st.iA[i] = [Decimal('0.0')] * size
            st.kA[i] = [Decimal('0.0')] * size
            st.lA[i] = [Decimal('0.0')] * size
        # B-fixed: matrix reset also clears computed-column tracking.
        self._iA_computed_cols = set()
        st.IHKk = []
        st.IHKt = []
        st.RSI = []
        st.CCI = []
        st.MOM = []
        st.AD = []
        st.OBV = []
        st.Force = []
        st.MFI = []
        st.DeM = []
        st.RVIm = []
        st.AC = []
        st.StdDev = []
        st.ATR = []
        st.ADX = []
        st.Regime = ["sRange"] * size
        st.Premium = [Decimal('0.0')] * size
        st.Discount = [Decimal('0.0')] * size
        st.HH = [Decimal('0.0')] * size
        st.LL = [Decimal('0.0')] * size
        st.k = [False] * size
        st.l = [False] * size
        st.U = []
        st.R = True
        st.D = Decimal('0.0')
        st.E = Decimal('0.0')
        st.K = False
        st.Z = Y_START + 1
        st.z = Y_START + 1
        st.O = Y_START + 1
        st.o = Y_START + 1
        st.r = 0
        st.W = Y_START + 1
        st.w = Y_START + 1
        st.I = 0
        st.iI = 0
        st.J = 0
        st.iJ = 0
        st.ij = 0
        st.toll = 0
        st.tally = "   "
        st.tick_tock = False
        st.iZ = Y_START + 1
        st.iz = Y_START + 1
        st.iW = Y_START + 1
        st.iw = Y_START + 1
        st.iO = Y_START + 1
        st.io = Y_START + 1
        st.ir = 0
        st.S = X_PERIOD
        st.T = X_PERIOD
        st.X_scan = Y_START
        st.Y_scan = Y_START
        st.FG = False
        st.signature = False
        st.signal = Decimal('0.0')
        st.FVG = -1
        st.BL = []
        st.BL_type = []
        st.bottomLine = "   "
        st.bL = "   "
        st.count = 0
        st.fvg_anchor_map = {}
        st.lPass = Decimal('0.0')
        st.ilPass = Decimal('0.0')
        st.kPass = Decimal('0.0')
        st.ikPass = Decimal('0.0')
        st.execution_fired = False
        st.projection_path = []
        st.projection_meta = {}
        st.projection_computed_at = None
        st.projection_trigger = ""

        self.ohlcv_history = saved_ohlcv
        st.price = saved_price
        st.Price = saved_Price
        st.iH = saved_iH
        st.iL = saved_iL
        st.tick = saved_tick
        st.on_track_runs = saved_on_track
        st.on_stand_runs = saved_on_stand
        st.signal_history = saved_signal_history
        st.authoritative_m = 0
        st.authoritative_n = 0
        st.authoritative_h = -1
        st.m_now = 0
        st.n_now = 0
        st.last_kronecker_m = 0
        st.last_kronecker_n = 0
        st.last_kronecker_h = -1
        st.last_provider = saved_provider
        st.last_volume = saved_volume
        st.last_inbound_message_id = saved_inbound_msg
        self._last_kronecker_bar = -1
        self._last_comment_line = saved_comment

        logger.info("ReSet   ")

    def _unify(self, j: int) -> Tuple[Decimal, Decimal]:
        st = self.state
        if j < 1 or len(self.ohlcv_history) < j + 1:
            st.iATR = Decimal('50.0')
            st.iStdDev = Decimal('50.0')
            return st.iATR, st.iStdDev
        end = len(self.ohlcv_history)
        start = end - (j + 1)
        window = self.ohlcv_history[start:end]
        high_prices = [d["high"] for d in window]
        low_prices = [d["low"] for d in window]
        close_prices = [d["close"] for d in window]

        atr_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            atr_list.append(atr(sub_high, sub_low, sub_close, j))
        maxATR = max(atr_list) if atr_list else Decimal('0.0')
        minATR = min(atr_list) if atr_list else Decimal('0.0')
        rangeATR = maxATR - minATR
        if rangeATR != Decimal('0.0'):
            st.iATR = Decimal('100.0') * ((atr_list[0] - minATR) / rangeATR)
        else:
            st.iATR = Decimal('50.0')
        if len(st.ATR) <= j:
            st.ATR.extend([Decimal('0.0')] * (j + 1 - len(st.ATR)))
        st.ATR[j] = atr_list[0] if atr_list else Decimal('0.0')

        sd_list: List[Decimal] = []
        for i in range(j + 1):
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            sd_list.append(stddev(sub_close, j))
        maxSD = max(sd_list) if sd_list else Decimal('0.0')
        minSD = min(sd_list) if sd_list else Decimal('0.0')
        rangeSD = maxSD - minSD
        if rangeSD != Decimal('0.0'):
            st.iStdDev = Decimal('100.0') * ((sd_list[0] - minSD) / rangeSD)
        else:
            st.iStdDev = Decimal('50.0')
        if len(st.StdDev) <= j:
            st.StdDev.extend([Decimal('0.0')] * (j + 1 - len(st.StdDev)))
        st.StdDev[j] = sd_list[0] if sd_list else Decimal('0.0')
        return st.iATR, st.iStdDev

    def _normalize(self, j: int) -> None:
        st = self.state
        y = st.y
        # M-1: explicit out-of-bounds guard at the top of the function.
        if j < 1 or len(self.ohlcv_history) < j + 1:
            return
        if j < y + 1 or j > X_PERIOD - 1:
            return
        col_i = j - (y + 1)
        if col_i < 0 or col_i >= (X_PERIOD - Y_START):
            return
        if col_i >= len(st.iA[0]) or col_i >= len(st.cA[0]):
            return
        # B-fixed: this column is now computed by _normalize().
        self._iA_computed_cols.add(col_i)
        end = len(self.ohlcv_history)
        window = self.ohlcv_history[end - (j + 1):end]
        close_prices = [d["close"] for d in window]
        open_prices = [d["open"] for d in window]
        high_prices = [d["high"] for d in window]
        low_prices = [d["low"] for d in window]
        volume_data = [d.get("volume", Decimal('0.0')) for d in window]

        if len(close_prices) >= j:
            upper, _, lower = bollinger_bands(close_prices, j, Decimal('2.0'))
            st.Suply = upper
            st.Demand = lower
        if len(close_prices) >= 2:
            upper_prev, _, lower_prev = bollinger_bands(close_prices[:-1], j, Decimal('2.0'))
            st.iSuply = upper_prev
            st.iDemand = lower_prev

        col_c = col_i

        adx_main_list: List[Decimal] = []
        plus_di_list: List[Decimal] = []
        minus_di_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            adx_main_list.append(self._compute_adx(sub_high, sub_low, sub_close, j))
            pd, md = self._compute_di(sub_high, sub_low, sub_close, j)
            plus_di_list.append(pd)
            minus_di_list.append(md)
        if adx_main_list:
            all_vals = adx_main_list + plus_di_list + minus_di_list
            maxADX = max(all_vals)
            minADX = min(all_vals)
            rangeADX = maxADX - minADX
            if rangeADX != Decimal('0.0'):
                iADX_val = abs(Decimal('100.0') * ((adx_main_list[0] - minADX) / rangeADX))
                cADX_val = abs(Decimal('100.0') * ((adx_main_list[1] - minADX) / rangeADX)) if len(adx_main_list) > 1 else iADX_val
                st.iA[0][col_i] = iADX_val
                st.cA[0][col_c] = cADX_val

        jSO = int(round(j * 3.0 / 5.0))
        if jSO < 1:
            jSO = 1
        k_stoch, d_stoch = stochastic(high_prices, low_prices, close_prices, j, 3, jSO)
        st.iA[1][col_i] = (k_stoch + d_stoch) / Decimal('2.0')
        if len(close_prices) > 1:
            k_p, d_p = stochastic(high_prices[:-1], low_prices[:-1], close_prices[:-1], j, 3, jSO)
            st.cA[1][col_c] = (k_p + d_p) / Decimal('2.0')

        rvi_list: List[Decimal] = []
        for i in range(j + 1):
            sub_open = open_prices[:len(open_prices) - i] if i > 0 else open_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            rvi_list.append(self._compute_rvi(sub_open, sub_close, j))
        if rvi_list:
            maxRVI = max(rvi_list)
            minRVI = min(rvi_list)
            rangeRVI = maxRVI - minRVI
            if rangeRVI != Decimal('0.0'):
                st.iA[2][col_i] = Decimal('100.0') * ((rvi_list[0] - minRVI) / rangeRVI)
                st.cA[2][col_c] = Decimal('100.0') * ((rvi_list[1] - minRVI) / rangeRVI) if len(rvi_list) > 1 else st.iA[2][col_i]

        ac_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            ac_list.append(abs(self._compute_ac(sub_high, sub_low, sub_close, j)))
        if ac_list:
            maxAC = max(ac_list)
            minAC = min(ac_list)
            rangeAC = maxAC - minAC
            if rangeAC != Decimal('0.0'):
                st.iA[3][col_i] = abs(Decimal('100.0') * ((ac_list[0] - minAC) / rangeAC))
                st.cA[3][col_c] = abs(Decimal('100.0') * ((ac_list[1] - minAC) / rangeAC)) if len(ac_list) > 1 else st.iA[3][col_i]

        force_list: List[Decimal] = []
        for i in range(j + 1):
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            sub_vol = volume_data[:len(volume_data) - i] if i > 0 else volume_data
            force_list.append(self._compute_force(sub_close, sub_vol, j))
        if force_list:
            maxForce = max(force_list)
            minForce = min(force_list)
            rangeForce = maxForce - minForce
            if rangeForce != Decimal('0.0'):
                st.iA[4][col_i] = Decimal('100.0') * ((force_list[0] - minForce) / rangeForce)
                st.cA[4][col_c] = Decimal('100.0') * ((force_list[1] - minForce) / rangeForce) if len(force_list) > 1 else st.iA[4][col_i]

        obv_list: List[Decimal] = []
        for i in range(j + 1):
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            sub_vol = volume_data[:len(volume_data) - i] if i > 0 else volume_data
            obv_list.append(self._compute_obv(sub_close, sub_vol))
        if obv_list:
            maxOBV = max(obv_list)
            minOBV = min(obv_list)
            rangeOBV = maxOBV - minOBV
            if rangeOBV != Decimal('0.0'):
                st.iA[5][col_i] = Decimal('100.0') * ((obv_list[0] - minOBV) / rangeOBV)
                st.cA[5][col_c] = Decimal('100.0') * ((obv_list[1] - minOBV) / rangeOBV) if len(obv_list) > 1 else st.iA[5][col_i]

        ad_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            sub_vol = volume_data[:len(volume_data) - i] if i > 0 else volume_data
            ad_list.append(self._compute_ad(sub_high, sub_low, sub_close, sub_vol))
        if ad_list:
            maxAD = max(ad_list)
            minAD = min(ad_list)
            rangeAD = maxAD - minAD
            if rangeAD != Decimal('0.0'):
                st.iA[6][col_i] = Decimal('100.0') * ((ad_list[0] - minAD) / rangeAD)
                st.cA[6][col_c] = Decimal('100.0') * ((ad_list[1] - minAD) / rangeAD) if len(ad_list) > 1 else st.iA[6][col_i]

        mfi_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            sub_vol = volume_data[:len(volume_data) - i] if i > 0 else volume_data
            mfi_list.append(self._compute_mfi(sub_high, sub_low, sub_close, sub_vol, j))
        if mfi_list:
            maxMFI = max(mfi_list)
            minMFI = min(mfi_list)
            rangeMFI = maxMFI - minMFI
            if rangeMFI != Decimal('0.0'):
                st.iA[7][col_i] = Decimal('100.0') * ((mfi_list[0] - minMFI) / rangeMFI)
                st.cA[7][col_c] = Decimal('100.0') * ((mfi_list[1] - minMFI) / rangeMFI) if len(mfi_list) > 1 else st.iA[7][col_i]

        mom_list: List[Decimal] = []
        for i in range(j + 1):
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            mom_list.append(self._compute_momentum(sub_close, j))
        if mom_list:
            maxMOM = max(mom_list)
            minMOM = min(mom_list)
            rangeMOM = maxMOM - minMOM
            if rangeMOM != Decimal('0.0'):
                st.iA[8][col_i] = Decimal('100.0') * ((mom_list[0] - minMOM) / rangeMOM)
                st.cA[8][col_c] = Decimal('100.0') * ((mom_list[1] - minMOM) / rangeMOM) if len(mom_list) > 1 else st.iA[8][col_i]

        dem_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            dem_list.append(self._compute_demarker(sub_high, sub_low, j))
        if dem_list:
            maxDM = max(dem_list)
            minDM = min(dem_list)
            rangeDM = maxDM - minDM
            if rangeDM != Decimal('0.0'):
                st.iA[9][col_i] = Decimal('100.0') * ((dem_list[0] - minDM) / rangeDM)
                st.cA[9][col_c] = Decimal('100.0') * ((dem_list[1] - minDM) / rangeDM) if len(dem_list) > 1 else st.iA[9][col_i]

        wpr_now = self._compute_wpr(high_prices, low_prices, close_prices, j) + Decimal('100.0')
        st.iA[10][col_i] = wpr_now
        if len(close_prices) > 1:
            wpr_prev = self._compute_wpr(high_prices[:-1], low_prices[:-1], close_prices[:-1], j) + Decimal('100.0')
            st.cA[10][col_c] = wpr_prev

        cci_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            cci_list.append(self._compute_cci(sub_high, sub_low, sub_close, j))
        if cci_list:
            maxCCI = max(cci_list)
            minCCI = min(cci_list)
            rangeCCI = maxCCI - minCCI
            if rangeCCI != Decimal('0.0'):
                st.iA[11][col_i] = Decimal('100.0') * ((cci_list[0] - minCCI) / rangeCCI)
                st.cA[11][col_c] = Decimal('100.0') * ((cci_list[1] - minCCI) / rangeCCI) if len(cci_list) > 1 else st.iA[11][col_i]

        rsi_list: List[Decimal] = []
        for i in range(j + 1):
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            rsi_list.append(rsi(sub_close, j))
        if rsi_list:
            maxRSI = max(rsi_list)
            minRSI = min(rsi_list)
            rangeRSI = maxRSI - minRSI
            if rangeRSI != Decimal('0.0'):
                st.iA[12][col_i] = Decimal('100.0') * ((rsi_list[0] - minRSI) / rangeRSI)
                st.cA[12][col_c] = Decimal('100.0') * ((rsi_list[1] - minRSI) / rangeRSI) if len(rsi_list) > 1 else st.iA[12][col_i]

        kIHK = int(round(j / 2.0))
        tIHK = int(round((kIHK + 1.0) / 3.0))
        if kIHK < 1:
            kIHK = 1
        if tIHK < 1:
            tIHK = 1
        ihk_curr = ichimoku(high_prices, low_prices, close_prices, tIHK, kIHK, j)
        ssa: List[Decimal] = []
        ssb: List[Decimal] = []
        chikou: List[Decimal] = []
        tenkan_list: List[Decimal] = []
        kijun_list: List[Decimal] = []
        for i in range(j + 1):
            sub_high = high_prices[:len(high_prices) - i] if i > 0 else high_prices
            sub_low = low_prices[:len(low_prices) - i] if i > 0 else low_prices
            sub_close = close_prices[:len(close_prices) - i] if i > 0 else close_prices
            if len(sub_close) < j:
                continue
            ihk_i = ichimoku(sub_high, sub_low, sub_close, tIHK, kIHK, j)
            ssa.append(ihk_i["senkou_a"])
            ssb.append(ihk_i["senkou_b"])
            tenkan_list.append(ihk_i["tenkan"])
            kijun_list.append(ihk_i["kijun"])
            c_idx = len(sub_close) - 1 - 26
            if c_idx >= 0:
                chikou.append(sub_close[c_idx])
        all_ihk: List[Decimal] = []
        all_ihk.extend(ssa)
        all_ihk.extend(ssb)
        all_ihk.extend(chikou)
        all_ihk.extend(tenkan_list)
        all_ihk.extend(kijun_list)
        if all_ihk:
            maxIHK = max(all_ihk)
            minIHK = min(all_ihk)
            rangeIHK = maxIHK - minIHK
            if rangeIHK != Decimal('0.0'):
                st.iIHKk = Decimal('100.0') * ((ihk_curr["kijun"] - minIHK) / rangeIHK)
                st.iIHKt = Decimal('100.0') * ((ihk_curr["tenkan"] - minIHK) / rangeIHK)
        else:
            st.iIHKk = ihk_curr["kijun"]
            st.iIHKt = ihk_curr["tenkan"]
        # POST-AUDIT FIX: keep the IHKk/IHKt series in step with the
        # scalars, exactly like ATR/StdDev in _unify(). The lists were
        # reset to [] and never written, so
        # get_indicator_series("IchimokuK"/"IchimokuT") always returned [].
        # Assignment (not append) keeps replay/live re-runs idempotent.
        if len(st.IHKk) <= j:
            st.IHKk.extend([Decimal('0.0')] * (j + 1 - len(st.IHKk)))
        if len(st.IHKt) <= j:
            st.IHKt.extend([Decimal('0.0')] * (j + 1 - len(st.IHKt)))
        st.IHKk[j] = st.iIHKk
        st.IHKt[j] = st.iIHKt

    def _compute_adx(self, high, low, close, period: int) -> Decimal:
        if len(close) < 2 * period + 1 or period <= 0:
            return Decimal('50.0')
        n = len(close)
        trs_fwd: List[Decimal] = []
        pdm_fwd: List[Decimal] = []
        mdm_fwd: List[Decimal] = []
        start = n - 2 * period
        if start < 1:
            start = 1
        for i in range(start, n):
            tr = max(
                high[i] - low[i],
                abs(high[i] - close[i - 1]),
                abs(low[i] - close[i - 1])
            )
            trs_fwd.append(tr)
            up_move = high[i] - high[i - 1]
            dn_move = low[i - 1] - low[i]
            pdm_fwd.append(up_move if up_move > dn_move and up_move > 0 else Decimal('0.0'))
            mdm_fwd.append(dn_move if dn_move > up_move and dn_move > 0 else Decimal('0.0'))
        if len(trs_fwd) < 2 * period:
            return Decimal('50.0')
        atr_k = sum(trs_fwd[:period]) / Decimal(period)
        plus_dm_k = sum(pdm_fwd[:period]) / Decimal(period)
        minus_dm_k = sum(mdm_fwd[:period]) / Decimal(period)
        dx_series: List[Decimal] = []
        plus_di = (Decimal('100.0') * plus_dm_k / atr_k) if atr_k != Decimal('0.0') else Decimal('0.0')
        minus_di = (Decimal('100.0') * minus_dm_k / atr_k) if atr_k != Decimal('0.0') else Decimal('0.0')
        di_sum = plus_di + minus_di
        if di_sum == Decimal('0.0'):
            dx_series.append(Decimal('0.0'))
        else:
            dx_series.append(Decimal('100.0') * abs(plus_di - minus_di) / di_sum)
        for k in range(period, len(trs_fwd)):
            atr_k = (atr_k * Decimal(period - 1) + trs_fwd[k]) / Decimal(period)
            plus_dm_k = (plus_dm_k * Decimal(period - 1) + pdm_fwd[k]) / Decimal(period)
            minus_dm_k = (minus_dm_k * Decimal(period - 1) + mdm_fwd[k]) / Decimal(period)
            plus_di = (Decimal('100.0') * plus_dm_k / atr_k) if atr_k != Decimal('0.0') else Decimal('0.0')
            minus_di = (Decimal('100.0') * minus_dm_k / atr_k) if atr_k != Decimal('0.0') else Decimal('0.0')
            di_sum = plus_di + minus_di
            if di_sum == Decimal('0.0'):
                dx_series.append(Decimal('0.0'))
            else:
                dx_series.append(Decimal('100.0') * abs(plus_di - minus_di) / di_sum)
        if len(dx_series) < period:
            return dx_series[-1] if dx_series else Decimal('50.0')
        adx_val = sum(dx_series[:period]) / Decimal(period)
        for k in range(period, len(dx_series)):
            adx_val = (adx_val * Decimal(period - 1) + dx_series[k]) / Decimal(period)
        return adx_val

    def _compute_di(self, high, low, close, period: int) -> Tuple[Decimal, Decimal]:
        if len(close) < period + 1 or period <= 0:
            return Decimal('50.0'), Decimal('50.0')
        trs: List[Decimal] = []
        plus_dm: List[Decimal] = []
        minus_dm: List[Decimal] = []
        for i in range(1, period + 1):
            tr = max(
                high[-i] - low[-i],
                abs(high[-i] - close[-i - 1]),
                abs(low[-i] - close[-i - 1])
            )
            trs.append(tr)
            up_move = high[-i] - high[-i - 1]
            dn_move = low[-i - 1] - low[-i]
            plus_dm.append(up_move if up_move > dn_move and up_move > 0 else Decimal('0.0'))
            minus_dm.append(dn_move if dn_move > up_move and dn_move > 0 else Decimal('0.0'))
        if len(trs) < period:
            return Decimal('50.0'), Decimal('50.0')
        atr_k = sum(trs[:period]) / Decimal(period)
        plus_dm_k = sum(plus_dm[:period]) / Decimal(period)
        minus_dm_k = sum(minus_dm[:period]) / Decimal(period)
        plus_di = (Decimal('100.0') * plus_dm_k / atr_k) if atr_k != Decimal('0.0') else Decimal('0.0')
        minus_di = (Decimal('100.0') * minus_dm_k / atr_k) if atr_k != Decimal('0.0') else Decimal('0.0')
        return plus_di, minus_di

    def _compute_rvi(self, open_prices, close_prices, period: int) -> Decimal:
        if len(close_prices) < period + 3 or period <= 0:
            return Decimal('50.0')
        n = len(close_prices)
        num_series: List[Decimal] = []
        den_series: List[Decimal] = []
        for i in range(3, n):
            num_i = (
                (close_prices[i] - open_prices[i])
                + Decimal('2.0') * (close_prices[i - 1] - open_prices[i - 1])
                + Decimal('2.0') * (close_prices[i - 2] - open_prices[i - 2])
                + (close_prices[i - 3] - open_prices[i - 3])
            )
            den_i = (
                abs(close_prices[i] - open_prices[i])
                + Decimal('2.0') * abs(close_prices[i - 1] - open_prices[i - 1])
                + Decimal('2.0') * abs(close_prices[i - 2] - open_prices[i - 2])
                + abs(close_prices[i - 3] - open_prices[i - 3])
            )
            num_series.append(num_i)
            den_series.append(den_i)
        if len(num_series) < period:
            return Decimal('50.0')
        num_sma = sum(num_series[-period:]) / Decimal(period)
        den_sma = sum(den_series[-period:]) / Decimal(period)
        if den_sma == Decimal('0.0'):
            return Decimal('50.0')
        return num_sma / den_sma

    def _compute_ac(self, high, low, close, period: int) -> Decimal:
        if len(close) < 40 or period <= 0:
            return Decimal('0.0')
        window = len(close)
        if window < 40:
            return Decimal('0.0')
        median = [(high[i] + low[i]) / Decimal('2.0') for i in range(window)]
        def sma_local(data, p):
            if len(data) < p or p <= 0:
                return Decimal('0.0')
            return sum(data[-p:]) / Decimal(p)
        ao_now = sma_local(median, 5) - sma_local(median, 34)
        ao_series: List[Decimal] = []
        for i in range(min(5, len(median))):
            sub = median[:len(median) - i] if i > 0 else median
            ao_series.append(sma_local(sub, 5) - sma_local(sub, 34))
        return ao_now - sma_local(ao_series, 5)

    def _compute_force(self, close, volume, period: int) -> Decimal:
        if len(close) < period + 1 or period <= 0:
            return Decimal('0.0')
        forces = []
        for i in range(1, period + 1):
            forces.append(volume[-i] * (close[-i] - close[-i - 1]))
        return sum(forces) / Decimal(period)

    def _compute_obv(self, close, volume) -> Decimal:
        if len(close) < 2:
            return Decimal('0.0')
        obv = Decimal('0.0')
        for i in range(1, len(close)):
            if close[i] > close[i - 1]:
                obv += volume[i] if i < len(volume) else Decimal('0.0')
            elif close[i] < close[i - 1]:
                obv -= volume[i] if i < len(volume) else Decimal('0.0')
        return obv

    def _compute_ad(self, high, low, close, volume) -> Decimal:
        if len(close) < 2:
            return Decimal('0.0')
        ad = Decimal('0.0')
        for i in range(len(close)):
            hl = high[i] - low[i]
            if hl > Decimal('0.0'):
                mfv = ((close[i] - low[i]) - (high[i] - close[i])) / hl * (volume[i] if i < len(volume) else Decimal('0.0'))
                ad += mfv
        return ad

    def _compute_mfi(self, high, low, close, volume, period: int) -> Decimal:
        if len(close) < period + 1 or period <= 0:
            return Decimal('50.0')
        pos_flow, neg_flow = Decimal('0.0'), Decimal('0.0')
        for i in range(1, period + 1):
            tp = (high[-i] + low[-i] + close[-i]) / Decimal('3.0')
            tp_prev = (high[-i - 1] + low[-i - 1] + close[-i - 1]) / Decimal('3.0')
            mf = tp * volume[-i]
            if tp > tp_prev:
                pos_flow += mf
            elif tp < tp_prev:
                neg_flow += mf
        if neg_flow == Decimal('0.0'):
            if pos_flow == Decimal('0.0'):
                return Decimal('50.0')
            return Decimal('100.0')
        mr = pos_flow / neg_flow
        return Decimal('100.0') - (Decimal('100.0') / (Decimal('1.0') + mr))

    def _compute_momentum(self, close, period: int) -> Decimal:
        if len(close) < period + 1 or period <= 0:
            return Decimal('0.0')
        return close[-1] - close[-period - 1]

    def _compute_demarker(self, high, low, period: int) -> Decimal:
        if len(high) < period + 1 or period <= 0:
            return Decimal('50.0')
        demax, demin = Decimal('0.0'), Decimal('0.0')
        for i in range(1, period + 1):
            if high[-i] > high[-i - 1]:
                demax += high[-i] - high[-i - 1]
            if low[-i] < low[-i - 1]:
                demin += low[-i - 1] - low[-i]
        total = demax + demin
        if total == Decimal('0.0'):
            return Decimal('50.0')
        return Decimal('100.0') * demax / total

    def _compute_wpr(self, high, low, close, period: int) -> Decimal:
        if len(close) < period or period <= 0:
            return Decimal('0.0')
        hh = max(high[-period:])
        ll = min(low[-period:])
        rng = hh - ll
        if rng == Decimal('0.0'):
            return Decimal('0.0')
        return Decimal('-100.0') * (hh - close[-1]) / rng

    def _compute_cci(self, high, low, close, period: int) -> Decimal:
        if len(close) < period or period <= 0:
            return Decimal('0.0')
        tp = [(high[-i] + low[-i] + close[-i]) / Decimal('3.0') for i in range(1, period + 1)]
        sma_tp = sum(tp) / Decimal(period)
        mad = sum(abs(x - sma_tp) for x in tp) / Decimal(period)
        if mad == Decimal('0.0'):
            return Decimal('0.0')
        return (tp[0] - sma_tp) / (Decimal('0.015') * mad)

    # ========================================================================
    # A-C2: _M() and _N() — ADX COUNTED EXACTLY ONCE
    # ========================================================================
    # The FF's M()/N() count ADX (iA[0]) exactly once: inside the
    # `for i in range(13)` loop. In Edition 2, a follow-up block re-tested
    # iA[0] with `_cmp_frac`, double-counting ADX. That ADX double-count
    # is removed here.
    # Cap is 14, not 13: 13 iA votes + 1 Ichimoku-pair vote
    # (iIHKt AND iIHKk both beyond the threshold). The Ichimoku vote is
    # a separate FF vote, not the removed ADX re-test, so m and n can
    # reach at most 14. H/L still fire at m/n >= 12, and the
    # δ(m−n−2)=1 gate is unchanged.
    # ========================================================================
    def _M(self, j: int) -> int:
        st = self.state
        y = st.y
        m = 0
        idx_i = j - (y + 1)
        idx_c = idx_i
        if idx_i < 0 or idx_i >= len(st.iA[0]):
            return 0
        if idx_c < 0 or idx_c >= len(st.cA[0]):
            idx_c = idx_i
        hh_val = st.HH[idx_i] if idx_i < len(st.HH) else Decimal('0.0')
        for i in range(13):
            iA_val = st.iA[i][idx_i]
            cA_val = st.cA[i][idx_c]
            kA_val = st.kA[i][idx_c]
            # C-3: ULP-safe comparison via _cmp_frac (exact rational).
            if st.Price > hh_val:
                if (_cmp_frac(iA_val, F_PLUS_GF_FRAC) > 0) or (cA_val < kA_val):
                    m += 1
            elif st.price > hh_val:
                if (_cmp_frac(iA_val, F_PLUS_GF_FRAC) > 0) or (iA_val < kA_val):
                    m += 1
            elif _cmp_frac(iA_val, F_PLUS_GF_FRAC) > 0:
                m += 1
        if (_cmp_frac(st.iIHKt, F_PLUS_GF_FRAC) > 0) and (_cmp_frac(st.iIHKk, F_PLUS_GF_FRAC) > 0):
            m += 1
        if st.Price > hh_val:
            for i in range(13):
                if idx_c < len(st.kA[i]) and idx_c < len(st.cA[i]):
                    st.kA[i][idx_c] = st.cA[i][idx_c]
            if idx_i < len(st.HH):
                st.HH[idx_i] = st.Price
        return m

    def _N(self, j: int) -> int:
        st = self.state
        y = st.y
        n = 0
        idx_i = j - (y + 1)
        idx_c = idx_i
        if idx_i < 0 or idx_i >= len(st.iA[0]):
            return 0
        if idx_c < 0 or idx_c >= len(st.cA[0]):
            idx_c = idx_i
        ll_val = st.LL[idx_i] if idx_i < len(st.LL) else Decimal('0.0')
        for i in range(13):
            iA_val = st.iA[i][idx_i]
            cA_val = st.cA[i][idx_c]
            lA_val = st.lA[i][idx_c]
            # C-3: ULP-safe comparison via _cmp_frac (exact rational).
            if st.Price < ll_val:
                if (_cmp_frac(iA_val, G_MINUS_GF_FRAC) < 0) or (cA_val > lA_val):
                    n += 1
            elif st.price < ll_val:
                if (_cmp_frac(iA_val, G_MINUS_GF_FRAC) < 0) or (iA_val > lA_val):
                    n += 1
            elif _cmp_frac(iA_val, G_MINUS_GF_FRAC) < 0:
                n += 1
        if (_cmp_frac(st.iIHKt, G_MINUS_GF_FRAC) < 0) and (_cmp_frac(st.iIHKk, G_MINUS_GF_FRAC) < 0):
            n += 1
        if st.Price < ll_val:
            for i in range(13):
                if idx_c < len(st.lA[i]) and idx_c < len(st.cA[i]):
                    st.lA[i][idx_c] = st.cA[i][idx_c]
            if idx_i < len(st.LL):
                st.LL[idx_i] = st.Price
        return n

    def _H(self, j: int) -> None:
        st = self.state
        idx = j - (st.y + 1)
        if idx < 0 or idx >= len(st.k):
            return
        m = self._M(j)
        st.m = m
        st.k[idx] = (m >= 12)
        st.authoritative_m = m
        st.authoritative_h = j
        st.last_kronecker_m = m
        st.last_kronecker_h = j
        st.m_now = m
        st.m = 0
        if st.k[idx]:
            logger.info(f"🔺 H() set k[{idx}] = True (m={m} >= 12) at bar j={j}")

    def _L(self, j: int) -> None:
        st = self.state
        idx = j - (st.y + 1)
        if idx < 0 or idx >= len(st.l):
            return
        n = self._N(j)
        st.n = n
        st.l[idx] = (n >= 12)
        st.authoritative_n = n
        st.authoritative_h = j
        st.last_kronecker_n = n
        st.last_kronecker_h = j
        st.n_now = n
        st.n = 0
        if st.l[idx]:
            logger.info(f"🔻 L() set l[{idx}] = True (n={n} >= 12) at bar j={j}")

    def _F(self, j: int, iH: Decimal, iL: Decimal) -> None:
        st = self.state
        y = st.y
        idx = j - (y + 1)
        if idx < 0 or idx >= len(st.k):
            return
        self._normalize(j)
        st.k[idx] = False
        st.l[idx] = False
        st.HH[idx] = iH
        st.LL[idx] = iL
        st.Premium[idx] = iH
        st.Discount[idx] = iL
        idx_c = idx
        if idx_c < 0 or idx_c >= len(st.cA[0]):
            idx_c = idx
        for i in range(13):
            if idx_c < len(st.kA[i]) and idx_c < len(st.cA[i]):
                st.kA[i][idx_c] = st.cA[i][idx_c]
                st.lA[i][idx_c] = st.cA[i][idx_c]
        if st.R and st.FG:
            target_size = X_PERIOD - Y_START
            while len(st.U) < target_size:
                st.U.append(False)
            if idx < len(st.U):
                st.U[idx] = True
            V = 0
            for i in range(y + 1, X_PERIOD):
                ui = i - (y + 1)
                if 0 <= ui < len(st.U) and st.U[ui]:
                    V += 1
            if V == target_size:
                st.R = False

    def _G(self) -> None:
        st = self.state
        y = st.y
        if len(self.ohlcv_history) < 2:
            return
        H = self.ohlcv_history[-2]["high"]
        L = self.ohlcv_history[-2]["low"]
        for j in range(y + 1, st.h + 1):
            if j == X_PERIOD:
                break
            idx = j - (y + 1)
            if idx < 0 or idx >= len(st.k):
                continue
            st.k[idx] = False
            st.l[idx] = False
            st.HH[idx] = H
            st.LL[idx] = L
            st.Premium[idx] = H
            st.Discount[idx] = L
            idx_c = idx
            if idx_c < 0 or idx_c >= len(st.cA[0]):
                idx_c = idx
            for i in range(13):
                if idx_c < len(st.kA[i]) and idx_c < len(st.cA[i]):
                    st.kA[i][idx_c] = st.cA[i][idx_c]
                    st.lA[i][idx_c] = st.cA[i][idx_c]

    def _J(self) -> None:
        st = self.state
        if st.I == st.iZ:
            st.J = st.iW
        elif st.I == st.iW:
            st.J = st.iZ
        if st.iI == st.iz:
            st.iJ = st.iw
        elif st.iI == st.iw:
            st.iJ = st.iz

    def _O(self, inp: int, inp0: int, inp1: int, inp2: bool, inp3: bool) -> bool:
        st = self.state
        y = st.y
        idx = inp0 - (y + 1)
        if idx < 0 or idx >= len(st.Regime):
            return inp3
        regime = st.Regime[idx]
        is_range = (regime == "sRange" or regime == "tRange")
        if (inp < inp1) and is_range:
            return inp3
        if (regime != "sRange") and (regime != "tRange"):
            return not inp3
        return not inp3

    def _R(self, j: int) -> None:
        st = self.state
        if j <= st.J:
            st.O = j
            st.iO = j
        if (j > st.J) and (j < st.r):
            st.O = j
            st.iO = j
            st.r = j
        elif j > st.J:
            st.r = j
        if j <= st.iJ:
            st.o = j
            st.io = j
        if (j > st.iJ) and (j < st.ir):
            st.o = j
            st.io = j
            st.ir = j
        elif j > st.iJ:
            st.ir = j

    def _KC(self) -> None:
        st = self.state
        if st.E != Decimal('0.0') and (not st.A) and (not st.B) and st.v and st.signal < st.E:
            st.invert = not st.KC
        if st.D != Decimal('0.0') and (not st.B) and (not st.A) and st.u and st.signal > st.D:
            st.invert = not st.KC

    def _on_hold(self, inp: int, inp0: str, inp1: str) -> bool:
        st = self.state
        idx = inp - (st.y + 1)
        if idx < 0 or idx >= len(st.Regime):
            return False
        return st.Regime[idx] == inp0 or st.Regime[idx] == inp1

    def _on_fire(self, inp: int, inp0: str, inp1: str) -> bool:
        st = self.state
        idx = inp - (st.y + 1)
        if idx < 0 or idx >= len(st.Regime):
            return False
        return st.Regime[idx] != inp0 and st.Regime[idx] != inp1

    def _on_point(self) -> None:
        st = self.state
        y = st.y
        for j in range(y + 1, X_PERIOD):
            idx = j - (y + 1)
            if idx < 0 or idx >= len(st.Regime):
                break
            self._unify(j)
            self._normalize(j)
            if st.iStdDev < Decimal('50.0') and st.iATR > Decimal('50.0'):
                if st.Regime[idx] != "Stable":
                    self._H(j)
                    self._L(j)
                    if self._on_fire(j, "sVolatile", "tVolatile"):
                        st.Regime[idx] = "sVolatile"
            elif st.iStdDev < Decimal('50.0') and st.iATR < Decimal('50.0'):
                if st.Regime[idx] != "Stable":
                    self._R(j)
                    self._H(j)
                    self._L(j)
                    if self._on_fire(j, "sRange", "tRange"):
                        st.Regime[idx] = "sRange"
            elif self._on_fire(j, "sTrend", "tTrend"):
                st.Regime[idx] = "sTrend"

    def _on_bar(self) -> None:
        st = self.state
        y = st.y
        for j in range(y + 1, X_PERIOD):
            idx = j - (y + 1)
            if idx < 0 or idx >= len(st.Regime):
                break
            self._unify(j)
            self._normalize(j)
            if st.iStdDev < Decimal('50.0') and st.iATR > Decimal('50.0'):
                if st.Regime[idx] != "Stable":
                    if st.Regime[idx] != "tVolatile":
                        self._F(j, st.iH, st.iL)
                        self._H(j)
                        self._L(j)
                        st.Regime[idx] = "tVolatile"
            elif st.iStdDev < Decimal('50.0') and st.iATR < Decimal('50.0'):
                if st.Regime[idx] != "Stable":
                    self._R(j)
                    self._H(j)
                    self._L(j)
                    if st.Regime[idx] != "tRange":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tRange"
            elif (st.Regime[idx] != "tTrend" and st.Regime[idx] != "sTrend"
                  and st.LL[idx] < st.Discount[idx]
                  and st.HH[idx] > st.Premium[idx]):
                st.Regime[idx] = "Stable"
            else:
                if st.Regime[idx] != "tTrend":
                    self._F(j, st.iH, st.iL)
                    st.Regime[idx] = "tTrend"

        if len(self.ohlcv_history) >= y + 1:
            close_prices = [d["close"] for d in self.ohlcv_history[-y - 1:]]
            st.Stock, _, st.Sale = bollinger_bands(close_prices, y)
            if len(close_prices) > 1:
                st.iStock, _, st.iSale = bollinger_bands(close_prices[:-1], y)
            else:
                st.iStock = st.Stock
                st.iSale = st.Sale

        if len(self.ohlcv_history) >= 3:
            st.iopen = self.ohlcv_history[-3]["open"]
            st.iPrice = self.ohlcv_history[-3]["close"]
        elif len(self.ohlcv_history) >= 2:
            st.iopen = self.ohlcv_history[-2]["open"]
            st.iPrice = self.ohlcv_history[-2]["close"]
        elif len(self.ohlcv_history) >= 1:
            st.iopen = self.ohlcv_history[-1]["open"]
            st.iPrice = self.ohlcv_history[-1]["close"]

        st.lPass = st.Price if st.Price < st.open else st.open
        st.ilPass = st.iPrice if st.iPrice < st.iopen else st.iopen
        st.kPass = st.Price if st.Price > st.open else st.open
        st.ikPass = st.iPrice if st.iPrice > st.iopen else st.iopen

        self._execute_kronecker_block()

    # ========================================================================
    # D-1 / D-2 / D-3 / D-4 / D-11: THE EXECUTION LAYER — FF-EXACT
    # ========================================================================
    # The FF's execution layer is the toll-gate and the count-gate in
    # OnTick(), each running its own independent `if` chain. The port
    # preserves:
    #
    #   (a) The FF's `dime = mem;` pre-stamp at the top of each subblock.
    #       This is D-1. The `else if((mem==1)||(dime==1))` and
    #       `else if((mem==0)||(dime==0))` branches READ the pre-stamp.
    #       Without it, Edition 3 read a stale `dime` left over from the
    #       previous tick's _on_gaurd(0) — which may not have run at all
    #       if the previous tick was still in tick_tock.
    #
    #   (b) The independence of the toll block and the count block. This
    #       is D-2. In the FF both are `if` statements in the same tick;
    #       both fire if both counters are 1. Edition 3 short-circuited
    #       after the toll block, skipping the count block. The port no
    #       longer returns early.
    #
    #   (c) The FF's reset placement. This is D-3 and D-4. The FF's
    #       `toll = 0; tally = ""; count = 0; tally = ""; signal = 0;
    #       GF = true; signature = true;` are on the `signal = 0;` line
    #       at the end of each subblock. The helpers own the reset. The
    #       caller does not touch st.toll / st.count / st.signal /
    #       st.tally / st.GF / st.signature.
    #
    #   (d) The frozen commission. This is D-11. The FF computes
    #       `com = Commssion * Point` once at OnInit. The trigger
    #       `price >= signal + com` and `price <= signal - com` use the
    #       frozen value, not a dynamic recomputation.
    # ========================================================================
    def _execute_kronecker_block(self) -> None:
        st = self.state
        fg = ""
        if st.signal == Decimal('0.0'):
            return
        if st.price <= Decimal('0.0') or st.Price <= Decimal('0.0'):
            return

        # D-11: frozen commission (FF's `com` constant).
        com_price = self._com_price_frozen

        if st.price >= st.signal + com_price:
            # C-A1: FF's Alert("Long:", price) emitted as a UI toast + push.
            logger.info(f"🔵 Long: {st.price}")
            _emit_alert("long", {
                "price": str(st.price),
                "tick": int(st.tick),
                "h": int(st.h),
            })
            if st.count == 0 and st.tally == "Sell":
                st.count += 1
            st.tally = "Buy"
        if st.price <= st.signal - com_price:
            # C-A1: FF's Alert("Short:", price) emitted as a UI toast + push.
            logger.info(f"🔴 Short: {st.price}")
            _emit_alert("short", {
                "price": str(st.price),
                "tick": int(st.tick),
                "h": int(st.h),
            })
            if st.count == 0 and st.tally == "Buy":
                st.count += 1
            st.tally = "Sell"

        if st.tick_tock:
            return

        hh_idx = MIN_PERIOD - (st.y + 1)
        ll_idx = MIN_PERIOD - (st.y + 1)
        hh_anchor = st.HH[hh_idx] if 0 <= hh_idx < len(st.HH) else Decimal('0.0')
        ll_anchor = st.LL[ll_idx] if 0 <= ll_idx < len(st.LL) else Decimal('0.0')

        bullish_coherence = (
            (
                (st.Price > st.signal)
                or (st.Price > st.ikPass)
                or (st.price > st.kPass)
            )
            and (
                (
                    st.iC == st.Cc
                    and st.Price > hh_anchor
                )
                or (
                    st.jC == st.Cc
                    and st.Price >= ll_anchor
                    and (
                        (st.open >= st.Stock)
                        or (st.Price >= st.Stock)
                        or (st.open >= st.iStock)
                        or (st.Price >= st.iStock)
                    )
                )
            )
        )
        if bullish_coherence:
            logger.info(f"🟢 Buy: {st.price}")
            if st.toll == 0 and st.tally == "Sell":
                st.toll += 1
            if st.Price > st.signal:
                fg = "Up"
            st.tally = "Buy"

        bearish_coherence = (
            (
                (st.Price < st.signal)
                or (st.Price < st.ilPass)
                or (st.price < st.lPass)
            )
            and (
                (
                    st.jC == st.Cc
                    and st.Price < ll_anchor
                )
                or (
                    st.iC == st.Cc
                    and st.Price <= hh_anchor
                    and (
                        (st.open <= st.Sale)
                        or (st.Price <= st.Sale)
                        or (st.open <= st.iSale)
                        or (st.Price <= st.iSale)
                    )
                )
            )
        )
        if bearish_coherence:
            logger.info(f"🔴 Sell: {st.price}")
            if st.toll == 0 and st.tally == "Buy":
                st.toll += 1
            if st.Price < st.signal:
                fg = "Down"
            st.tally = "Sell"

        # D-2: both the toll block and the count block are evaluated in
        # the same tick. No early return. The FF's `if` order is:
        #   toll-buy, toll-sell, count-buy, count-sell.
        # D-3 / D-4: the helpers own the reset of st.toll, st.count,
        # st.signal, st.tally, st.GF, st.signature, and the subblock body's
        # own `signal = 0;` line is reproduced inside each helper.

        # --- toll-buy ---
        if st.toll == 1 and (st.tally == "Buy" or fg == "Up"):
            # C-A1: FF's Alert("🔷", "Diamond", fg) fires at the TOP of
            # the subblock, before the branch chain.
            self._last_dispatch_event = "Diamond"
            self._emit_execution_toast("Diamond", st.price, "NONE", -1, fg)
            self._dispatch_diamond_subblock(fg)
            return

        # --- toll-sell ---
        if st.toll == 1 and (st.tally == "Sell" or fg == "Down"):
            self._last_dispatch_event = "Ruby"
            self._emit_execution_toast("Ruby", st.price, "NONE", -1, fg)
            self._dispatch_ruby_subblock(fg)
            return

        # --- count-buy ---
        if st.count == 1 and (st.tally == "Buy" or fg == "Up"):
            self._last_dispatch_event = "Hawk"
            self._emit_execution_toast("Hawk", st.price, "NONE", -1, fg)
            self._dispatch_hawk_subblock(fg)
            return

        # --- count-sell ---
        if st.count == 1 and (st.tally == "Sell" or fg == "Down"):
            self._last_dispatch_event = "Dove"
            self._emit_execution_toast("Dove", st.price, "NONE", -1, fg)
            self._dispatch_dove_subblock(fg)
            return

    # A-C3: the stale `st.l_order_id if hasattr(st, 'l_order_id') else
    # st.lOrder_id` guard in the third branch of _dispatch_diamond_subblock
    # is replaced with the plain st.lOrder_id. The attribute l_order_id
    # does not exist on AEI_CoreState.
    #
    # D-1: the FF's `dime = mem;` pre-stamp is the first statement of the
    # subblock body. The `else if((mem==1)||(dime==1))` and
    # `else if((mem==0)||(dime==0))` branches read the pre-stamp.
    #
    # D-4: the `signal = 0; toll = 0; tally = ""; GF = true;
    # signature = true;` reset is at the end of the subblock, not in the
    # caller. The subblock body reads `signal` at its pre-dispatch value
    # during the branch chain.
    def _dispatch_diamond_subblock(self, fg: str) -> None:
        st = self.state
        # D-1: FF's `dime = mem;` pre-stamp.
        st.dime = st.mem
        if (st.prime == 0 and st.dime == 0) and fg == "Up":
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐂 Bull")
            self._emit_execution_toast("Bull", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif ((st.mem == 0 and st.dime == 0) or st.prime == 0) and fg == "" and st.price > st.signal:
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐂 Bull")
            self._emit_execution_toast("Bull", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif (st.prime == 1 or (st.mem == 0 and st.dime == 0)) and fg == "Up" and st.price > st.signal:
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐂 Bull")
            self._emit_execution_toast("Bull", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif ((st.mem == 0 and st.dime == 0) or st.prime == 1) and fg == "" and st.price > st.signal:
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐂 Bull")
            self._emit_execution_toast("Bull", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif st.Price > st.signal and (st.mem == 0 and st.dime == 0):
            if st.safety:
                self._B(st.price)
                if st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("🥃 Whisky")
                self._emit_execution_toast("Whisky", st.price, "BUY", st.lOrder_id, fg)
                self._Top(emit_toast=False)
                st.E = st.price
            else:
                logger.info("🥃 Whisky")
                self._emit_execution_toast("Whisky", st.price, "NONE", -1, fg)
                self._Top(emit_toast=False)
                st.E = st.price
                if not st.safety: st.safety = True
        elif st.mem == 1 or st.dime == 1:
            self._on_log()
            if st.safety:
                self._A(st.price)
                if not st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("🍷 Wine")
                self._emit_execution_toast("Wine", st.price, "SELL", st.kOrder_id, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
            else:
                logger.info("🍷 Wine")
                self._emit_execution_toast("Wine", st.price, "NONE", -1, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
                if not st.safety: st.safety = True
        else:
            logger.info("🍷 Wine")
            self._emit_execution_toast("Wine", st.price, "NONE", -1, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
            if not st.safety: st.safety = True
        # D-4: FF's `signal = 0; toll = 0; tally = ""; GF = true;
        # signature = true;` at the end of the subblock.
        st.signal = Decimal('0.0')
        st.toll = 0
        st.tally = ""
        st.GF = True
        st.signature = True
        st.execution_fired = True
        try:
            self._project_arc_length(trigger="execution")
        except Exception as e:
            logger.warning(f"Projection refresh (diamond) failed: {e}")

    def _dispatch_ruby_subblock(self, fg: str) -> None:
        st = self.state
        # D-1: FF's `dime = mem;` pre-stamp.
        st.dime = st.mem
        if fg == "Down" and (st.prime == 1 and st.dime == 1):
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐻 Bear")
            self._emit_execution_toast("Bear", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif ((st.mem == 1 and st.dime == 1) or st.prime == 1) and fg == "" and st.price < st.signal:
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐻 Bear")
            self._emit_execution_toast("Bear", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif st.price < st.signal and fg == "Down" and (st.prime == 0 or (st.mem == 1 and st.dime == 1)):
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐻 Bear")
            self._emit_execution_toast("Bear", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif ((st.mem == 1 and st.dime == 1) or st.prime == 0) and fg == "" and st.price < st.signal:
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🐻 Bear")
            self._emit_execution_toast("Bear", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif st.Price < st.signal and (st.mem == 1 and st.dime == 1):
            if st.safety:
                self._A(st.price)
                if not st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("🍷 Wine")
                self._emit_execution_toast("Wine", st.price, "SELL", st.kOrder_id, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
            else:
                logger.info("🍷 Wine")
                self._emit_execution_toast("Wine", st.price, "NONE", -1, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
                if not st.safety: st.safety = True
        elif st.mem == 0 or st.dime == 0:
            self._on_log()
            if st.safety:
                self._B(st.price)
                if st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("🥃 Whisky")
                self._emit_execution_toast("Whisky", st.price, "BUY", st.lOrder_id, fg)
                self._Top(emit_toast=False)
                st.E = st.price
            else:
                logger.info("🥃 Whisky")
                self._emit_execution_toast("Whisky", st.price, "NONE", -1, fg)
                self._Top(emit_toast=False)
                st.E = st.price
                if not st.safety: st.safety = True
        else:
            logger.info("🥃 Whisky")
            self._emit_execution_toast("Whisky", st.price, "NONE", -1, fg)
            self._Top(emit_toast=False)
            st.E = st.price
            if not st.safety: st.safety = True
        # D-4: FF's reset at the end of the subblock.
        st.signal = Decimal('0.0')
        st.toll = 0
        st.tally = ""
        st.GF = True
        st.signature = True
        st.execution_fired = True
        try:
            self._project_arc_length(trigger="execution")
        except Exception as e:
            logger.warning(f"Projection refresh (ruby) failed: {e}")

    def _dispatch_hawk_subblock(self, fg: str) -> None:
        st = self.state
        # D-1: FF's `dime = mem;` pre-stamp.
        st.dime = st.mem
        if (st.prime == 0 and st.dime == 0) and fg == "Up":
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🦅 Hawk")
            self._emit_execution_toast("Hawk", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif ((st.mem == 0 and st.dime == 0) or st.prime == 0) and fg == "" and st.price > st.signal:
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🦅 Hawk")
            self._emit_execution_toast("Hawk", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif (st.prime == 1 or (st.mem == 0 and st.dime == 0)) and fg == "Up" and st.price > st.signal:
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🦅 Hawk")
            self._emit_execution_toast("Hawk", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif ((st.mem == 0 and st.dime == 0) or st.prime == 1) and fg == "" and st.price > st.signal:
            st.dime = 0; st.mem = 0
            self._B(st.price)
            if st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🦅 Hawk")
            self._emit_execution_toast("Hawk", st.price, "BUY", st.lOrder_id, fg)
            self._Top(emit_toast=False)
            st.E = st.price
        elif st.Price > st.signal and (st.mem == 0 and st.dime == 0):
            if st.safety:
                self._B(st.price)
                if st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("💧 Watter")
                self._emit_execution_toast("Watter", st.price, "BUY", st.lOrder_id, fg)
                self._Top(emit_toast=False)
                st.E = st.price
            else:
                logger.info("💧 Watter")
                self._emit_execution_toast("Watter", st.price, "NONE", -1, fg)
                self._Top(emit_toast=False)
                st.E = st.price
                if not st.safety: st.safety = True
        elif st.mem == 1 or st.dime == 1:
            self._on_log()
            if st.safety:
                self._A(st.price)
                if not st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("🩸 Blood")
                self._emit_execution_toast("Blood", st.price, "SELL", st.kOrder_id, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
            else:
                logger.info("🩸 Blood")
                self._emit_execution_toast("Blood", st.price, "NONE", -1, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
                if not st.safety: st.safety = True
        else:
            logger.info("🩸 Blood")
            self._emit_execution_toast("Blood", st.price, "NONE", -1, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
            if not st.safety: st.safety = True
        # D-4: FF's reset at the end of the subblock.
        st.signal = Decimal('0.0')
        st.count = 0
        st.tally = ""
        st.GF = True
        st.signature = True
        st.execution_fired = True
        try:
            self._project_arc_length(trigger="execution")
        except Exception as e:
            logger.warning(f"Projection refresh (hawk) failed: {e}")

    def _dispatch_dove_subblock(self, fg: str) -> None:
        st = self.state
        # D-1: FF's `dime = mem;` pre-stamp.
        st.dime = st.mem
        if fg == "Down" and (st.prime == 1 and st.dime == 1):
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🕊️ Dove")
            self._emit_execution_toast("Dove", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif ((st.mem == 1 and st.dime == 1) or st.prime == 1) and fg == "" and st.price < st.signal:
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🕊️ Dove")
            self._emit_execution_toast("Dove", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif st.price < st.signal and fg == "Down" and (st.prime == 0 or (st.mem == 1 and st.dime == 1)):
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🕊️ Dove")
            self._emit_execution_toast("Dove", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif ((st.mem == 1 and st.dime == 1) or st.prime == 0) and fg == "" and st.price < st.signal:
            st.dime = 1; st.mem = 1
            self._A(st.price)
            if not st.C: self._P(st.price)
            else: self._Q(st.price)
            logger.info("🕊️ Dove")
            self._emit_execution_toast("Dove", st.price, "SELL", st.kOrder_id, fg)
            self._Bott(emit_toast=False)
            st.D = st.price
        elif st.Price < st.signal and (st.mem == 1 and st.dime == 1):
            if st.safety:
                self._A(st.price)
                if not st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("🩸 Blood")
                self._emit_execution_toast("Blood", st.price, "SELL", st.kOrder_id, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
            else:
                logger.info("🩸 Blood")
                self._emit_execution_toast("Blood", st.price, "NONE", -1, fg)
                self._Bott(emit_toast=False)
                st.D = st.price
                if not st.safety: st.safety = True
        elif st.mem == 0 or st.dime == 0:
            self._on_log()
            if st.safety:
                self._B(st.price)
                if st.C: self._P(st.price)
                else: self._Q(st.price)
                logger.info("💧 Watter")
                self._emit_execution_toast("Watter", st.price, "BUY", st.lOrder_id, fg)
                self._Top(emit_toast=False)
                st.E = st.price
            else:
                logger.info("💧 Watter")
                self._emit_execution_toast("Watter", st.price, "NONE", -1, fg)
                self._Top(emit_toast=False)
                st.E = st.price
                if not st.safety: st.safety = True
        else:
            logger.info("💧 Watter")
            self._emit_execution_toast("Watter", st.price, "NONE", -1, fg)
            self._Top(emit_toast=False)
            st.E = st.price
            if not st.safety: st.safety = True
        # D-4: FF's reset at the end of the subblock.
        st.signal = Decimal('0.0')
        st.count = 0
        st.tally = ""
        st.GF = True
        st.signature = True
        st.execution_fired = True
        try:
            self._project_arc_length(trigger="execution")
        except Exception as e:
            logger.warning(f"Projection refresh (dove) failed: {e}")

    def _on_call(self) -> None:
        st = self.state
        y = st.y
        j = y + 1
        while j < st.X_scan + 2:
            idx = j - (y + 1)
            if idx < 0 or idx >= len(st.Regime):
                break
            self._unify(j)
            self._normalize(j)
            if st.Suply <= st.price or st.iSuply <= st.price or st.iSuply <= st.iH:
                i = j
                st.I = st.iW
                st.iZ = i
                st.Z = i
                if st.iw != 0 and st.jC == st.Cc:
                    st.h = st.I
                st.iC = st.C
                st.jC = not st.C
                if self._on_hold(j, "sTrend", "tTrend"):
                    st.iz = i
                    st.z = i
                    st.iI = st.iw
                    self._H(j)
                if st.X_scan != X_PERIOD - 1:
                    st.X_scan += 1
            if st.Demand >= st.price or st.iDemand >= st.price or st.iDemand >= st.iL:
                i = j
                st.I = st.iZ
                st.iW = i
                st.W = i
                if st.iz != 0 and st.iC == st.Cc:
                    st.h = st.I
                st.jC = st.C
                st.iC = not st.C
                if self._on_hold(j, "sTrend", "tTrend"):
                    st.iw = i
                    st.w = i
                    st.iI = st.iz
                    self._L(j)
                if st.X_scan != X_PERIOD - 1:
                    st.X_scan += 1
            j += 1
        st.X_scan = y

    def _on_track(self) -> None:
        st = self.state
        st.on_track_runs += 1
        y = st.y
        st.S = X_PERIOD
        st.T = X_PERIOD
        st.X_scan = y
        st.Y_scan = y
        is_now = self.ohlcv_history[-1]["timestamp"] if self.ohlcv_history else datetime.now()
        scan_limit = 4 * MAX_PERIOD
        s = X_PERIOD - 1
        safety_counter = 0
        safety_max = scan_limit * 2
        while s < st.S:
            safety_counter += 1
            if safety_counter > safety_max:
                logger.warning(f"⚠️ OnTrack() safety cap hit at s={s}; aborting scan")
                break
            if s >= scan_limit:
                break
            if s < 0:
                s += 1
                continue
            idx = s - (y + 1)
            if idx < 0:
                s += 1
                continue
            if idx >= len(st.Regime):
                ext = idx - len(st.Regime) + 1
                st.Regime.extend(["sRange"] * ext)
                st.k.extend([False] * ext)
                st.l.extend([False] * ext)
                st.HH.extend([Decimal('0.0')] * ext)
                st.LL.extend([Decimal('0.0')] * ext)
                st.Premium.extend([Decimal('0.0')] * ext)
                st.Discount.extend([Decimal('0.0')] * ext)
            j = s
            self._normalize(j)
            self._unify(j)
            if st.Suply <= st.price or st.iSuply <= st.price or st.iSuply <= st.iH:
                i = s
                st.I = st.iW
                st.Z = MAX_PERIOD
                st.iZ = i
                st.T += 1
                st.iC = st.C
                if st.iw != 0 and st.jC == st.Cc:
                    st.h = st.I
                st.jC = not st.C
                if st.iStdDev > Decimal('50.0'):
                    st.S += 1
                    st.iz = i
                    st.iI = st.iw
                    self._H(j)
                elif st.iATR < Decimal('50.0'):
                    st.S += 1
                    st.iO = i
                    st.io = i
                    self._H(j)
                else:
                    self._H(j)
                    if is_now != st.t:
                        if self._on_fire(j, "Stable", "tVolatile"):
                            self._F(j, st.iH, st.iL)
                            st.Regime[idx] = "tVolatile"
                        else:
                            st.Regime[idx] = "sVolatile"
                    st.S += 1
            if st.Demand >= st.price or st.iDemand >= st.price or st.iDemand >= st.iL:
                i = s
                st.I = st.iZ
                st.W = MAX_PERIOD
                st.iW = i
                st.T += 1
                st.jC = st.C
                if st.iz != 0 and st.iC == st.Cc:
                    st.h = st.I
                st.iC = not st.C
                if st.iStdDev > Decimal('50.0'):
                    st.S += 1
                    st.iw = i
                    st.iI = st.iz
                    self._L(j)
                elif st.iATR < Decimal('50.0'):
                    st.S += 1
                    st.iO = i
                    st.io = i
                    self._L(j)
                else:
                    self._L(j)
                    if is_now != st.t:
                        if self._on_fire(j, "Stable", "tVolatile"):
                            self._F(j, st.iH, st.iL)
                            st.Regime[idx] = "tVolatile"
                        else:
                            st.Regime[idx] = "sVolatile"
                    st.S += 1
            s += 1
        second_scan_start = X_PERIOD - 1
        second_scan_end = st.S if st.S > X_PERIOD - 1 else X_PERIOD
        s = second_scan_start
        while s < second_scan_end:
            idx = s - (y + 1)
            if idx < 0:
                s += 1
                continue
            j = s
            self._normalize(j)
            self._unify(j)
            if st.iStdDev < Decimal('50.0') and st.iATR < Decimal('50.0'):
                self._R(j)
                self._L(j)
                self._H(j)
            s += 1
        st.S = X_PERIOD
        st.T = X_PERIOD
        if st.Z != scan_limit and st.Z >= st.z:
            j = MAX_PERIOD - 1
            st.z = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        elif st.Z != scan_limit and st.Z < st.z:
            j = MAX_PERIOD
            st.z = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        else:
            j = X_PERIOD - 1
            st.z = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        if st.W != scan_limit and st.W >= st.w:
            j = MAX_PERIOD - 1
            st.w = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        elif st.W != scan_limit and st.W < st.w:
            j = MAX_PERIOD
            st.w = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        else:
            j = X_PERIOD - 1
            st.w = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"

    def _on_stand(self) -> None:
        st = self.state
        st.on_stand_runs += 1
        y = st.y
        st.S = X_PERIOD
        st.T = X_PERIOD
        st.X_scan = y
        st.Y_scan = y
        is_now = self.ohlcv_history[-1]["timestamp"] if self.ohlcv_history else datetime.now()
        s = y + 1
        while s > st.Y_scan:
            if s == 1:
                break
            if s < 0:
                break
            idx = s - (y + 1)
            if idx < 0:
                s -= 1
                continue
            if idx >= len(st.Regime):
                ext = idx - len(st.Regime) + 1
                st.Regime.extend(["sRange"] * ext)
                st.k.extend([False] * ext)
                st.l.extend([False] * ext)
                st.HH.extend([Decimal('0.0')] * ext)
                st.LL.extend([Decimal('0.0')] * ext)
                st.Premium.extend([Decimal('0.0')] * ext)
                st.Discount.extend([Decimal('0.0')] * ext)
            j = s
            st.ir = 0
            st.ij = 0
            self._normalize(j)
            self._unify(j)
            if st.Suply <= st.price or st.iSuply <= st.price or st.iSuply <= st.iH:
                i = s
                st.I = st.iW
                st.Z = MIN_PERIOD + 1
                st.iZ = i
                st.T -= 1
                st.iC = st.C
                if st.iw != 0 and st.jC == st.Cc:
                    st.h = st.I
                st.jC = not st.C
                if st.X_scan != st.Y_scan and st.iz == 0 and st.iStdDev > Decimal('50.0'):
                    st.ij = i
                    st.iz = i
                    st.iI = st.iw
                    self._H(j)
                    if st.ir == 0 and st.Y_scan != 2:
                        st.Y_scan -= 1
                elif st.X_scan != st.Y_scan and st.iO == 0 and st.iATR < Decimal('50.0'):
                    st.iO = i
                    st.ir = i
                    self._H(j)
                    if st.ij == 0 and st.Y_scan != 2:
                        st.Y_scan -= 1
                elif st.X_scan == st.Y_scan:
                    self._H(j)
                    if is_now != st.t:
                        if self._on_fire(j, "Stable", "tVolatile"):
                            self._F(j, st.iH, st.iL)
                            st.Regime[idx] = "tVolatile"
                        else:
                            st.Regime[idx] = "sVolatile"
                    if st.Y_scan != 2 and st.X_scan != 2:
                        st.Y_scan -= 1
                        st.X_scan -= 1
            if st.Demand >= st.price or st.iDemand >= st.price or st.iDemand >= st.iL:
                i = s
                st.I = st.iZ
                st.W = MIN_PERIOD + 1
                st.iW = i
                st.T -= 1
                st.jC = st.C
                if st.iz != 0 and st.iC == st.Cc:
                    st.h = st.I
                st.iC = not st.C
                if st.X_scan != st.Y_scan and st.iw == 0 and st.iStdDev > Decimal('50.0'):
                    st.ij = i
                    st.iw = i
                    st.iI = st.iz
                    self._L(j)
                    if st.ir == 0 and st.Y_scan != 2:
                        st.Y_scan -= 1
                elif st.X_scan != st.Y_scan and st.iO == 0 and st.iATR < Decimal('50.0'):
                    st.iO = i
                    st.io = i
                    st.ir = 0
                    self._L(j)
                    if st.ij == 0 and st.Y_scan != 2:
                        st.Y_scan -= 1
                elif st.X_scan == st.Y_scan:
                    self._L(j)
                    if is_now != st.t:
                        if self._on_fire(j, "Stable", "tVolatile"):
                            self._F(j, st.iH, st.iL)
                            st.Regime[idx] = "tVolatile"
                        else:
                            st.Regime[idx] = "sVolatile"
                    if st.Y_scan != 2 and st.X_scan != 2:
                        st.Y_scan -= 1
                        st.X_scan -= 1
            else:
                if st.Y_scan != 2 and st.X_scan != 2:
                    st.Y_scan -= 1
                    st.X_scan -= 1
            s -= 1
        second_scan_start = st.Y_scan + 1
        second_scan_end = y + 1
        if second_scan_start < second_scan_end:
            s = second_scan_start
            while s < second_scan_end:
                idx = s - (y + 1)
                if idx < 0:
                    s += 1
                    continue
                j = s
                self._normalize(j)
                self._unify(j)
                if st.iStdDev < Decimal('50.0') and st.iATR < Decimal('50.0'):
                    self._R(j)
                    self._L(j)
                    self._H(j)
                s += 1
        st.X_scan = y
        st.Y_scan = y
        if st.Z != 2 and st.Z >= st.z:
            j = MIN_PERIOD
            st.z = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        elif st.Z != 2 and st.Z < st.z:
            j = MIN_PERIOD + 1
            st.z = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        else:
            j = y + 1
            st.z = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        if st.W != 2 and st.W >= st.w:
            j = MIN_PERIOD
            st.w = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        elif st.W != 2 and st.W < st.w:
            j = MIN_PERIOD + 1
            st.w = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"
        else:
            j = y + 1
            st.w = j
            idx = j - (y + 1)
            if 0 <= idx < len(st.Regime):
                if is_now != st.t:
                    if st.Regime[idx] != "tTrend":
                        self._F(j, st.iH, st.iL)
                        st.Regime[idx] = "tTrend"
                    else:
                        st.Regime[idx] = "sTrend"

    def _on_goe(self) -> None:
        st = self.state
        if st.signal != Decimal('0.0'):
            return
        if self._on_gaurd(0) and st.KC:
            if ((st.h == st.io and st.z > st.o) or (st.h == st.iO and st.Z > st.O) or (st.h == st.iz and st.Z > st.z) or (st.h == st.iZ and st.Z < st.z)):
                if (not st.C) and (not st.c):
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sign. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
                else:
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sig. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
            elif (st.h == st.io) or (st.h == st.iZ) or (st.h == st.iz) or (st.h == st.iO):
                if (not st.C) and (not st.c):
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sig. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
                else:
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sign. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
        elif self._on_gaurd(0) != st.KC:
            if ((st.h == st.io and st.z > st.o) or (st.h == st.iO and st.Z > st.O) or (st.h == st.iz and st.Z > st.z) or (st.h == st.iZ and st.Z < st.z)):
                if (not st.C) or (not st.c):
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sign. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
                else:
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sig. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
            elif (st.h == st.io) or (st.h == st.iZ) or (st.h == st.iz) or (st.h == st.iO):
                if (not st.C) or (not st.c):
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sig. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
                else:
                    st.prime = 1; self._G(); self._signal(); st.tick_tock = True; st.tag = 1
                    logger.info(f"🟥 Sign. (Goe) price={st.price} h={st.h} Z={st.iZ} z={st.iz} O={st.iO} o={st.io}")
            self._KC()

    def _on_toe(self) -> None:
        st = self.state
        if st.signal != Decimal('0.0'):
            return
        if self._on_gaurd(0) and st.KC:
            if ((st.h == st.io and st.w > st.o) or (st.h == st.iO and st.W > st.O) or (st.h == st.iw and st.W > st.w) or (st.h == st.iW and st.W < st.w)):
                if (not st.C) and (not st.c):
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sig. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
                else:
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sign. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
            elif (st.h == st.io) or (st.h == st.iW) or (st.h == st.iw) or (st.h == st.iO):
                if (not st.C) and (not st.c):
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sign. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
                else:
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sig. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
        elif self._on_gaurd(0) != st.KC:
            if ((st.h == st.io and st.w > st.o) or (st.h == st.iO and st.W > st.O) or (st.h == st.iw and st.W > st.w) or (st.h == st.iW and st.W < st.w)):
                if (not st.C) or (not st.c):
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sig. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
                else:
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sign. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
            elif (st.h == st.io) or (st.h == st.iW) or (st.h == st.iw) or (st.h == st.iO):
                if (not st.C) or (not st.c):
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sign. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
                else:
                    st.prime = 0; self._G(); self._signal(); st.tick_tock = True; st.tag = 0
                    logger.info(f"🟩 Sig. (Toe) price={st.price} h={st.h} W={st.iW} w={st.iw} O={st.iO} o={st.io}")
            self._KC()

    def _signal(self) -> None:
        st = self.state
        if st.price <= Decimal('0.0'):
            return
        m_local = st.authoritative_m
        n_local = st.authoritative_n
        self._last_kronecker_bar = st.authoritative_h if st.authoritative_h >= 0 else st.h
        # B-fixed (P0, B-fixed §5.1): H/L gate. Below the gate there is no
        # signal — nothing is recorded, toasted, or counted, and there is
        # no NEUTRAL branch. _last_kronecker_bar above still tracks the
        # Kronecker evaluation; it is diagnostics, not a signal count.
        # AUDIT FIX 4: gate is checked BEFORE any live-signal mutation.
        # Previously _signal assigned st.signal / count / toll / tally
        # and then returned below the gate, leaving a live st.signal set
        # to the current price with no record — and since _on_goe/_on_toe
        # early-return while st.signal != 0, that stranded signal blocked
        # further Goe/Toe evaluation until dispatch cleared it.
        if not (m_local >= 12 or n_local >= 12):
            return
        st.ab = not st.ba
        st.count = 0
        st.toll = 0
        st.tally = " "
        st.signal = st.price
        self._imbalance_fire_count += 1
        self._last_signal_time = datetime.now()

        signal_type = "BUY" if m_local >= 12 else "SELL"

        regime_idx = st.h - (st.y + 1)
        regime = st.Regime[regime_idx] if 0 <= regime_idx < len(st.Regime) else "Unknown"
        bar_timestamp = None
        if self.ohlcv_history:
            bar_timestamp = self.ohlcv_history[-1]["timestamp"]
            if isinstance(bar_timestamp, datetime):
                bar_timestamp = bar_timestamp.isoformat()
        signal_record = {
            "timestamp": datetime.now().isoformat(),
            "bar_timestamp": bar_timestamp,
            "type": signal_type,
            "price": float(st.price),
            "signal_level": float(st.signal),
            "regime": regime,
            "m_count": int(m_local),
            "n_count": int(n_local),
            "tick": int(st.tick),
            "h_bar": int(st.h),
            "source": "Goe" if st.prime == 1 else ("Toe" if st.prime == 0 else "Kronecker"),
        }
        st.signal_history.append(signal_record)
        if len(st.signal_history) > st.max_signal_history:
            st.signal_history = st.signal_history[-st.max_signal_history:]
        st.last_signal_at = signal_record["timestamp"]
        logger.info(f"🎯 SIGNAL #{self._imbalance_fire_count}: type={signal_type} @ {st.price}, tick={st.tick}, h={st.h}, m={m_local}, n={n_local}, regime={regime}")
        _emit_toast("signal", {
            "type": signal_type,
            "price": str(st.price),
            "signal_level": str(st.signal),
            "m": int(m_local),
            "n": int(n_local),
            "h": int(st.h),
            "regime": regime,
            "tick": int(st.tick),
            "source": signal_record["source"],
        })
        # B-fixed: no second alert toast. One signal event -> exactly one
        # "signal" toast (emitted above via _emit_toast). The old inverted
        # signal-alert call is deleted, and the signal-alert method itself
        # is deleted below.

    def _on_gaurd(self, inp: int) -> bool:
        """Port of ÆEA.mq4 OnGaurd(inp).

        m-4 NOTE: The FF's `if((price <D) && (D!=0))` branch is
        unreachable only when E <= D. When D < E, the branch is
        reachable and the port faithfully mirrors the FF's control
        flow. The MQL4 source itself writes the branch after an
        if/else where both paths return, so the branch is dead in
        the common case E <= D; the port preserves both semantics.
        """
        st = self.state
        if st.price > st.E and st.E != Decimal('0.0'):
            if st.signature and inp != -1:
                st.dime = 0
            return True
        else:
            if st.signature and inp != -1:
                st.dime = 1
            return False
        if st.price < st.D and st.D != Decimal('0.0'):
            if st.signature and inp != -1:
                st.dime = 1
            return True
        else:
            if st.signature and inp != -1:
                st.dime = 0
            return False

    def _on_log(self) -> None:
        st = self.state
        if st.dime == 0:
            logger.info("🕊️ Flying")
        elif st.dime == 1:
            logger.info("🔻 Falling")
        else:
            logger.info("⏳ Wait/Decern")

    def _A(self, price: Decimal) -> None:
        st = self.state
        closed_any = False
        if st.v and st.lOrder_id != -1:
            logger.info(f"🔴 A(): Close long #{st.lOrder_id} at {price}")
            self._close_order(st.lOrder_id, price)
            st.lOrder_id = -1
            st.has_open_long = False
            closed_any = True
        elif st.v and st.kOrder_id != -1:
            logger.info(f"🔴 A(): Close short #{st.kOrder_id} at {price}")
            self._close_order(st.kOrder_id, price)
            st.kOrder_id = -1
            st.has_open_short = False
            closed_any = True
        st.E = Decimal('0.0')
        st.A = True
        st.B = False
        st.K = False
        st.Buy = -1
        st.trailing_stop_active = False
        st.trailing_stop_price = Decimal('0.0')
        st.trailing_take_profit = Decimal('0.0')
        self._emit_execution_toast("A", price, "CLOSE", -1, "A_close" if closed_any else "A_no_position")

    def _B(self, price: Decimal) -> None:
        st = self.state
        closed_any = False
        if st.u and st.kOrder_id != -1:
            logger.info(f"🔵 B(): Close short #{st.kOrder_id} at {price}")
            self._close_order(st.kOrder_id, price)
            st.kOrder_id = -1
            st.has_open_short = False
            closed_any = True
        elif st.u and st.lOrder_id != -1:
            logger.info(f"🔵 B(): Close long #{st.lOrder_id} at {price}")
            self._close_order(st.lOrder_id, price)
            st.lOrder_id = -1
            st.has_open_long = False
            closed_any = True
        st.D = Decimal('0.0')
        st.A = False
        st.B = True
        st.K = False
        st.Sell = -1
        st.trailing_stop_active = False
        st.trailing_stop_price = Decimal('0.0')
        st.trailing_take_profit = Decimal('0.0')
        self._emit_execution_toast("B", price, "CLOSE", -1, "B_close" if closed_any else "B_no_position")

    def _open_order(self, side: str, price: Decimal, sl: Decimal, tp: Decimal, lot: Decimal) -> int:
        if getattr(self, "_replaying_history", False):
            return -1
        ticket = self._next_ticket
        self._next_ticket += 1
        order = Order(ticket=ticket, side=side, entry=price, sl=sl, tp=tp, lot=lot)
        self.orders.append(order)
        return ticket

    def _close_order(self, ticket: int, price: Decimal) -> bool:
        if getattr(self, "_replaying_history", False):
            return False
        for o in self.orders:
            if o.ticket == ticket and o.closed_at is None:
                o.closed_at = datetime.now()
                o.close_price = price
                return True
        return False

    def _P(self, price: Decimal) -> None:
        st = self.state
        if price <= Decimal('0.0'):
            return
        self._S()
        ask_price = self.price_history[-1].ask if self.price_history else price
        bid_price = self.price_history[-1].bid if self.price_history else price
        target = self._get_next_topological_target("BUY", ask_price)
        if target > Decimal('0.0') and self._will_pass_spread_in_pnl(ask_price, target, "BUY"):
            if st.Buy >= 0 and (st.A or not st.B) and (st.u or not st.v):
                if st.C:
                    ticket = self._open_order("BUY", ask_price, self._bSL, self._bTP, LOT_SIZE)
                    st.lOrder_id = ticket
                    st.has_open_long = True
                    st.trailing_stop_entry = ask_price
                    st.trailing_stop_side = "LONG"
                    st.Buy = 0 if st.Buy == -1 else st.Buy + 1
                    logger.info(f"🟢 P(): BUY executed #{ticket} at {ask_price}, target={target}")
        else:
            self._A(price)
            logger.info("⚠️ P(): BUY rejected — projected PnL <= spread friction")

        target = self._get_next_topological_target("SELL", bid_price)
        if target > Decimal('0.0') and self._will_pass_spread_in_pnl(bid_price, target, "SELL"):
            if st.Sell >= 0 and (not st.A or st.B) and (not st.u or st.v):
                if not st.C:
                    ticket = self._open_order("SELL", bid_price, self._sSL, self._sTP, LOT_SIZE)
                    st.kOrder_id = ticket
                    st.has_open_short = True
                    st.trailing_stop_entry = bid_price
                    st.trailing_stop_side = "SHORT"
                    st.Sell = 0 if st.Sell == -1 else st.Sell + 1
                    logger.info(f"🔴 P(): SELL executed #{ticket} at {bid_price}, target={target}")
        else:
            self._B(price)
            logger.info("⚠️ P(): SELL rejected — projected PnL <= spread friction")

    def _Q(self, price: Decimal) -> None:
        st = self.state
        if price <= Decimal('0.0'):
            return
        self._S()
        ask_price = self.price_history[-1].ask if self.price_history else price
        bid_price = self.price_history[-1].bid if self.price_history else price
        target = self._get_next_topological_target("SELL", bid_price)
        if target > Decimal('0.0') and self._will_pass_spread_in_pnl(bid_price, target, "SELL"):
            if st.Sell >= 0 and (not st.A or st.B) and (not st.u or st.v):
                if st.C:
                    ticket = self._open_order("SELL", bid_price, self._sSL, self._sTP, LOT_SIZE)
                    st.kOrder_id = ticket
                    st.has_open_short = True
                    st.trailing_stop_entry = bid_price
                    st.trailing_stop_side = "SHORT"
                    st.Sell = 0 if st.Sell == -1 else st.Sell + 1
                    logger.info(f"🔴 Q(): SELL executed #{ticket} at {bid_price}, target={target}")
        else:
            self._B(price)
            logger.info("⚠️ Q(): SELL rejected — projected PnL <= spread friction")

        target = self._get_next_topological_target("BUY", ask_price)
        if target > Decimal('0.0') and self._will_pass_spread_in_pnl(ask_price, target, "BUY"):
            if st.Buy >= 0 and (st.A or not st.B) and (st.u or not st.v):
                if not st.C:
                    ticket = self._open_order("BUY", ask_price, self._bSL, self._bTP, LOT_SIZE)
                    st.lOrder_id = ticket
                    st.has_open_long = True
                    st.trailing_stop_entry = ask_price
                    st.trailing_stop_side = "LONG"
                    st.Buy = 0 if st.Buy == -1 else st.Buy + 1
                    logger.info(f"🟢 Q(): BUY executed #{ticket} at {ask_price}, target={target}")
        else:
            self._A(price)
            logger.info("⚠️ Q(): BUY rejected — projected PnL <= spread friction")

    def _S(self) -> None:
        st = self.state
        point = self._point_size if self._point_size > Decimal('0.0') else Decimal('0.00001')
        # D-11: use the frozen commission (FF's `com` constant).
        com_local = self._com_price_frozen
        sl_price = STOP_LOSS * point
        tp_price = TAKE_PROFIT * point
        bid = st.price
        ask = st.price
        if self.price_history:
            bid = self.price_history[-1].bid
            ask = self.price_history[-1].ask
        if STOP_LOSS != Decimal('0.0'):
            self._sSL = bid + sl_price - com_local
            self._bSL = ask - sl_price + com_local
        if TAKE_PROFIT != Decimal('0.0'):
            self._sTP = bid - tp_price
            self._bTP = ask + tp_price

    def _execute_trailing_stop(self) -> None:
        if getattr(self, "_replaying_history", False):
            return
        st = self.state
        has_long = st.has_open_long
        has_short = st.has_open_short
        if not (has_long or has_short):
            if st.trailing_stop_active:
                logger.info("📉 Trailing stop deactivated — no open orders")
                st.trailing_stop_active = False
                st.trailing_stop_price = Decimal('0.0')
                st.trailing_take_profit = Decimal('0.0')
                st.trailing_stop_entry = Decimal('0.0')
                st.trailing_stop_side = ""
            return
        regime_col = 0
        if 0 <= regime_col < len(st.Regime):
            regime = st.Regime[regime_col]
            if regime in ("tStable", "tCoherent"):
                return
        if st.price <= Decimal('0.0'):
            return
        if not st.trailing_stop_active:
            st.trailing_stop_active = True
            st.trailing_stop_entry = st.price
            st.trailing_stop_price = st.price
            st.trailing_stop_side = "LONG" if has_long else "SHORT"
            if has_long:
                st.trailing_take_profit = st.price * Decimal('1.02')
            else:
                st.trailing_take_profit = st.price * Decimal('0.98')
            logger.info(f"🎯 Trailing stop ACTIVATED at {st.trailing_stop_price}, TP={st.trailing_take_profit}, direction={st.trailing_stop_side}")
            return
        if len(self.price_history) > 0:
            last = self.price_history[-1]
            current_spread = last.ask - last.bid
        else:
            current_spread = Decimal('0.0')
        com_price = self._com_price_frozen
        point_size = self._point_size if self._point_size > Decimal('0.0') else Decimal('0.00001')
        friction_points = (current_spread + com_price) / point_size
        safety_buffer = Decimal('1.0')
        min_trail_threshold = (friction_points + safety_buffer) * point_size
        if has_long:
            pnl_points = (st.price - st.trailing_stop_entry) / point_size
        else:
            pnl_points = (st.trailing_stop_entry - st.price) / point_size
        if pnl_points <= (friction_points + safety_buffer):
            return
        trail_step = max(min_trail_threshold, pnl_points * point_size * Decimal('0.3'))
        new_sl = st.trailing_stop_price
        topological_target = Decimal('0.0')
        if has_long:
            for ji in range(st.y + 1, X_PERIOD):
                jidx = ji - (st.y + 1)
                if jidx < len(st.Premium) and st.Premium[jidx] > st.price and st.Premium[jidx] != Decimal('0.0'):
                    topological_target = st.Premium[jidx]
                    break
            slDistance = max(trail_step, STOP_LOSS * point_size)
            proposedSL = st.price - slDistance
            if ((proposedSL > st.trailing_stop_price or st.trailing_stop_price == Decimal('0.0')) and (topological_target == Decimal('0.0') or proposedSL < (topological_target - min_trail_threshold))):
                new_sl = proposedSL
            tpDistance = Decimal('0.0')
            if topological_target > Decimal('0.0'):
                tpDistance = max(topological_target - st.price, TAKE_PROFIT * point_size)
            else:
                tpDistance = max(trail_step * Decimal('2.0'), TAKE_PROFIT * point_size)
            proposedTP = st.price + tpDistance
            if proposedTP > (st.price + min_trail_threshold):
                st.trailing_take_profit = proposedTP
        else:
            for ji in range(st.y + 1, X_PERIOD):
                jidx = ji - (st.y + 1)
                if jidx < len(st.Discount) and st.Discount[jidx] < st.price and st.Discount[jidx] != Decimal('0.0'):
                    topological_target = st.Discount[jidx]
                    break
            slDistance = max(trail_step, STOP_LOSS * point_size)
            proposedSL = st.price + slDistance
            if ((st.trailing_stop_price == Decimal('0.0') or proposedSL < st.trailing_stop_price) and (topological_target == Decimal('0.0') or proposedSL > (topological_target + min_trail_threshold))):
                new_sl = proposedSL
            tpDistance = Decimal('0.0')
            if topological_target > Decimal('0.0'):
                tpDistance = max(st.price - topological_target, TAKE_PROFIT * point_size)
            else:
                tpDistance = max(trail_step * Decimal('2.0'), TAKE_PROFIT * point_size)
            proposedTP = st.price - tpDistance
            if proposedTP < (st.price - min_trail_threshold):
                st.trailing_take_profit = proposedTP
        if new_sl != st.trailing_stop_price:
            st.trailing_stop_price = new_sl
            logger.info(f"📈 Trailing stop updated to {st.trailing_stop_price} (PnL={pnl_points}pts, friction={friction_points}pts)")
        if has_long and st.price >= st.trailing_take_profit:
            logger.info(f"✅ TP hit (LONG) at {st.price} / TP={st.trailing_take_profit}")
            if st.lOrder_id != -1:
                self._close_order(st.lOrder_id, st.price)
            st.trailing_stop_active = False
            st.trailing_stop_price = Decimal('0.0')
            st.trailing_take_profit = Decimal('0.0')
            st.trailing_stop_entry = Decimal('0.0')
            st.trailing_stop_side = ""
            st.has_open_long = False
            st.lOrder_id = -1
        elif has_short and st.price <= st.trailing_take_profit:
            logger.info(f"✅ TP hit (SHORT) at {st.price} / TP={st.trailing_take_profit}")
            if st.kOrder_id != -1:
                self._close_order(st.kOrder_id, st.price)
            st.trailing_stop_active = False
            st.trailing_stop_price = Decimal('0.0')
            st.trailing_take_profit = Decimal('0.0')
            st.trailing_stop_entry = Decimal('0.0')
            st.trailing_stop_side = ""
            st.has_open_short = False
            st.kOrder_id = -1

    def _get_next_topological_target(self, side: str, current_price: Decimal) -> Decimal:
        st = self.state
        for ji in range(st.y + 1, X_PERIOD - 1):
            jidx = ji - (st.y + 1)
            if side == "BUY":
                if jidx < len(st.Premium) and st.Premium[jidx] > current_price and st.Premium[jidx] != Decimal('0.0'):
                    return st.Premium[jidx]
            elif side == "SELL":
                if jidx < len(st.Discount) and st.Discount[jidx] < current_price and st.Discount[jidx] != Decimal('0.0'):
                    return st.Discount[jidx]
        if side == "BUY" and st.Sale > current_price:
            return st.Sale
        if side == "SELL" and st.Stock < current_price:
            return st.Stock
        return Decimal('0.0')

    def _will_pass_spread_in_pnl(self, entry_price: Decimal, target_price: Decimal, side: str) -> bool:
        if len(self.price_history) > 0:
            last = self.price_history[-1]
            current_spread = last.ask - last.bid
        else:
            current_spread = Decimal('0.0')
        point_size = self._point_size if self._point_size > Decimal('0.0') else Decimal('0.00001')
        if point_size <= Decimal('0.0'):
            return False
        com_price = self._com_price_frozen
        if com_price < Decimal('0.0'):
            com_price = Decimal('0.0')
        friction_points = (current_spread + com_price) / point_size
        projected_distance = abs(target_price - entry_price)
        projected_pnl_points = projected_distance / point_size
        safety_buffer = Decimal('1.0')
        if side == "BUY":
            if target_price <= entry_price:
                return False
            return projected_pnl_points > (friction_points + safety_buffer)
        if side == "SELL":
            if target_price >= entry_price:
                return False
            return projected_pnl_points > (friction_points + safety_buffer)
        return False

    def _Top(self, emit_toast: bool = True) -> None:
        st = self.state
        _digits = SYMBOL_DIGITS.get(SYMBOL, SYMBOL_DIGITS_DEFAULT)
        price_str = f"{st.price:.{_digits}f}"
        created = False
        if not any(abs(p - st.price) < Decimal('0.00001') for p in st.BL):
            st.BL.append(st.price)
            st.BL_type.append("top")
            st.FVG += 1
            anchor_idx = len(st.BL) - 1
            st.bL = price_str
            logger.info(f"▲ Top(): Blue FVG line at {price_str}, FVG={st.FVG}, idx={anchor_idx}")
            created = True
        # AUDIT FIX 1: honour emit_toast. The anchor commit above is
        # unconditional (state); only the toast is gated. Dispatch
        # subblocks call _Top(emit_toast=False) because they already
        # emitted their execution toast for the same event.
        if emit_toast:
            _emit_toast("fvg", {
                "action": "commit" if created else "duplicate",
                "type": "top",
                "price": price_str,
                "idx": int(len(st.BL) - 1) if created else int(st.FVG),
                "tick": int(st.tick),
            })

    def _Bott(self, emit_toast: bool = True) -> None:
        st = self.state
        _digits = SYMBOL_DIGITS.get(SYMBOL, SYMBOL_DIGITS_DEFAULT)
        price_str = f"{st.price:.{_digits}f}"
        created = False
        if not any(abs(p - st.price) < Decimal('0.00001') for p in st.BL):
            st.BL.append(st.price)
            st.BL_type.append("bott")
            st.FVG += 1
            anchor_idx = len(st.BL) - 1
            st.bL = price_str
            logger.info(f"▼ Bott(): Red FVG line at {price_str}, FVG={st.FVG}, idx={anchor_idx}")
            created = True
        # AUDIT FIX 1: honour emit_toast. See _Top above.
        if emit_toast:
            _emit_toast("fvg", {
                "action": "commit" if created else "duplicate",
                "type": "bott",
                "price": price_str,
                "idx": int(len(st.BL) - 1) if created else int(st.FVG),
                "tick": int(st.tick),
            })

    def _emit_execution_toast(self, event: str, price: Decimal, side: str, ticket: int, reason: str) -> None:
        st = self.state
        _emit_toast("execution", {
            "event": event,
            "price": str(price),
            "side": side,
            "ticket": int(ticket),
            "reason": reason,
            "tick": int(st.tick),
        })
        # B-fixed: no second execution toast. _emit_toast above is the
        # single execution toast. The old inverted execution-alert call is
        # deleted, and the execution-alert method itself is deleted below.

    def _populate_indicator_matrix(self) -> None:
        with _ENGINE_LOCK:
            self._populate_indicator_matrix_locked()

    def _populate_indicator_matrix_locked(self) -> None:
        # Legacy entry point. It now means full determination via replay,
        # not just a matrix recompute, so prime/dime/mem, Regime, k/l,
        # HH/LL and the signal state are determined from history.
        # Callers that need only the live tick path should not call this;
        # _on_point / _on_bar already maintain the matrix per tick.
        self._redetermine_from_history_locked(trigger="populate")

    def _replay_history_locked(self, trigger: str = "history_seed") -> Dict[str, Any]:
        """Replay every bar in ``ohlcv_history`` through the real tick path.

        Each bar is fed to ``_on_tick_locked`` with ``ohlcv_history`` set to
        the prefix ending at that bar, so ``_normalize(j)`` sees the last
        ``j + 1`` bars ending at that bar, ``_on_point`` / ``_on_bar`` /
        ``_on_call`` / ``_on_stand`` / ``_on_goe`` / ``_on_toe`` run, and
        ``prime`` / ``dime`` / ``mem`` / ``tag`` / ``Regime`` / ``k`` / ``l``
        / ``HH`` / ``LL`` / ``signal`` / ``D`` / ``E`` are determined from
        history instead of staying at their reset values.

        Live-only side effects are suppressed and restored: no orders,
        no toasts, no pushes, no Telegram sends, no trailing-stop closes,
        no per-execution projection, and no inflation of tick, signal
        history, or live counters. Live orders and live price history are
        preserved.
        """
        global _REPLAYING_HISTORY
        st = self.state
        history = list(self.ohlcv_history)
        if not history:
            return {"ok": False, "error": "no_history", "bars": 0, "simulated": True}
        saved_tick = st.tick
        saved_signal_history = list(st.signal_history)
        saved_last_signal_at = st.last_signal_at
        saved_orders = list(self.orders)
        saved_next_ticket = self._next_ticket
        saved_l_order = st.lOrder_id
        saved_k_order = st.kOrder_id
        saved_has_long = st.has_open_long
        saved_has_short = st.has_open_short
        saved_buy = st.Buy
        saved_sell = st.Sell
        saved_trailing = (st.trailing_stop_active, st.trailing_stop_price,
                          st.trailing_take_profit, st.trailing_stop_entry,
                          st.trailing_stop_side)
        saved_price_history = list(self.price_history)
        saved_imbalance = self._imbalance_fire_count
        saved_last_signal_time = self._last_signal_time
        saved_last_kronecker = self._last_kronecker_bar
        saved_execution_fired = st.execution_fired
        saved_dispatch = self._last_dispatch_event
        # Pure determination: reset prime/dime/mem/tag so a re-determine
        # cannot inherit stale live values when replay never sets them.
        self._OnReInit_locked()
        st.prime = -1
        st.dime = -1
        st.mem = -1
        st.tag = -1
        self.ohlcv_history = list(history)
        self._replaying_history = True
        _REPLAYING_HISTORY = True
        self._replay_saw_gf = False
        bars_replayed = 0
        try:
            self.price_history = []
            for idx, bar in enumerate(history):
                self.ohlcv_history = list(history[:idx + 1])
                close = bar.get("close") or Decimal('0.0')
                if not isinstance(close, Decimal) or close <= Decimal('0.0'):
                    continue
                vol = bar.get("volume")
                if vol is not None and isinstance(vol, Decimal) and vol > Decimal('0.0'):
                    st.last_volume = vol
                if bar.get("provider"):
                    st.last_provider = str(bar.get("provider"))
                pd = PriceData(
                    bid=close, ask=close, close=close,
                    open=bar.get("open") or close,
                    high=bar.get("high") or close,
                    low=bar.get("low") or close,
                    volume=vol if isinstance(vol, Decimal) else Decimal('0.0'),
                    timestamp=bar.get("timestamp") or datetime.now(),
                    provider=str(bar.get("provider") or ""),
                )
                self.price_history.append(pd)
                if len(self.price_history) > 1000:
                    self.price_history = self.price_history[-1000:]
                try:
                    self._on_tick_locked(pd)
                except Exception:
                    logger.exception("history replay tick failed")
                bars_replayed += 1
            self.ohlcv_history = list(history)
        finally:
            self._replaying_history = False
            _REPLAYING_HISTORY = False
            st.tick = saved_tick
            st.signal_history = saved_signal_history
            st.last_signal_at = saved_last_signal_at
            self.orders = saved_orders
            self._next_ticket = saved_next_ticket
            st.lOrder_id = saved_l_order
            st.kOrder_id = saved_k_order
            st.has_open_long = saved_has_long
            st.has_open_short = saved_has_short
            st.Buy = saved_buy
            st.Sell = saved_sell
            (st.trailing_stop_active, st.trailing_stop_price,
             st.trailing_take_profit, st.trailing_stop_entry,
             st.trailing_stop_side) = saved_trailing
            self.price_history = saved_price_history
            self._imbalance_fire_count = saved_imbalance
            self._last_signal_time = saved_last_signal_time
            self._last_kronecker_bar = saved_last_kronecker
            st.execution_fired = saved_execution_fired
            self._last_dispatch_event = saved_dispatch
        last = history[-1]
        st.t = last.get("timestamp")
        self._last_price_update = last.get("timestamp")
        return {"ok": True, "bars": len(history), "bars_replayed": bars_replayed,
                "replay_saw_gf": bool(self._replay_saw_gf), "simulated": True}

    def _redetermine_from_history_locked(self, trigger: str = "history_seed") -> Dict[str, Any]:
        """(Re-)determine array + state values from the bars already in
        ``ohlcv_history`` - WITHOUT fetching anything.

        This is the shared tail of every history path: startup seed,
        ``/symbol`` change, ``/reset``, ``/start_feed``. It is deliberately
        separate from the fetch so ``/reset`` can re-determine from the
        preserved bars instead of re-downloading them.

        Steps:
        1. Replay every bar through the real tick path
           (``_replay_history_locked``) - this determines the indicator
           matrix AND the state machine: Regime, k/l, HH/LL,
           Premium/Discount, prime/dime/mem, signal, D/E, m/n.
        2. ``_project_arc_length`` - arc projection from the determined
           state, computed once at the end (not per replayed bar).
        """
        st = self.state
        if not self.ohlcv_history:
            return {"ok": False, "error": "no_history", "bars": 0, "simulated": True}
        last = self.ohlcv_history[-1]
        last_close = last.get("close") or Decimal('0.0')
        if st.price <= Decimal('0.0') and last_close > Decimal('0.0'):
            st.price = last_close
        out = self._replay_history_locked(trigger=trigger)
        if last.get("provider"):
            st.last_provider = str(last.get("provider"))
        if last.get("volume") is not None:
            st.last_volume = last.get("volume")
        # Anchor the bar clock on the last historical bar, so the first
        # live tick in the same minute UPDATES that bar instead of
        # appending a duplicate bar for the same minute.
        st.t = last.get("timestamp")
        self._last_price_update = last.get("timestamp")
        self._project_arc_length(trigger=trigger)
        return {
            "ok": True,
            "bars": len(self.ohlcv_history),
            "bars_replayed": out.get("bars_replayed", 0),
            "replay_saw_gf": out.get("replay_saw_gf", False),
            "symbol": SYMBOL,
            "provider": str(st.last_provider or ""),
            "engine_initialized": bool(st.FG),
            "indicator_populate_count": int(self._indicator_populate_count),
            "prime": int(st.prime),
            "dime": int(st.dime),
            "mem": int(st.mem),
            "simulated": True,
        }

    def seed_history(self, limit: int = 200) -> Dict[str, Any]:
        """Load the last ``limit`` 1m bars AND determine array/state values
        from them.

        The original ``start_feed`` loaded 200 bars but only populated the
        indicator matrix; it never forced initialisation from history, so
        ``k``/``l``/``HH``/``LL``/``Premium``/``Discount``/``Regime`` stayed
        at their reset values until the state machine happened to fill
        them tick by tick. This is the fix: history is not just stored,
        it is *determined*.

        On a short/failed fetch the previously loaded bars are left
        untouched and the result reports ``ok: False`` - the engine then
        falls back to organic first-tick initialisation, exactly as the
        original did.
        """
        with _ENGINE_LOCK:
            return self._seed_history_locked(limit=limit)

    def _seed_history_locked(self, limit: int = 200) -> Dict[str, Any]:
        try:
            limit_i = int(limit or 200)
        except Exception:
            limit_i = 200
        if limit_i < 1:
            limit_i = 200
        try:
            historical = self.feed.get_historical_klines(limit=limit_i)
        except Exception as e:
            logger.warning(f"⚠️ Historical data fetch failed: {e}")
            return {"ok": False, "error": "history_fetch_failed", "detail": str(e), "bars": len(self.ohlcv_history), "simulated": True}
        if not historical:
            logger.warning("⚠️ Feed returned no historical bars; engine will initialize organically.")
            return {"ok": False, "error": "no_history", "bars": len(self.ohlcv_history), "simulated": True}
        # C-5 gate, same as update_price: only real observations enter
        # ohlcv_history. A feed row with a zero/placeholder close must not
        # poison the matrix.
        clean = []
        for b in historical:
            try:
                c = b.get("close")
                if isinstance(c, Decimal) and c > Decimal('0.0'):
                    clean.append(b)
            except Exception:
                continue
        if len(clean) < MIN_HISTORY_WINDOW:
            logger.info(f"⏳ Feed returned {len(clean)} usable historical bars (need >= {MIN_HISTORY_WINDOW}). Keeping them; engine will initialize organically.")
            self.ohlcv_history = clean
            return {"ok": False, "error": "insufficient_history", "bars": len(clean), "need": MIN_HISTORY_WINDOW, "simulated": True}
        self.ohlcv_history = clean
        logger.info(f"✅ Loaded {len(clean)} historical bars from feed for {self.feed.active_symbol()} (provider={self.feed.last_provider()})")
        out = self._redetermine_from_history_locked(trigger="history_seed")
        out["fetched"] = len(clean)
        return out

    def start_feed(self) -> Dict[str, Any]:
        """Original ``AEI_Bot.start_feed``, minus the thread: seed the
        last 200 bars, determine array/state values from them, then take
        one live tick.

        In this single-repo rendition the main loop is always running, so
        ``/start_feed`` is an idempotent re-seed + resume: it also clears
        the dashboard pause flag so the feed runs again.
        """
        _set_dashboard_paused(False)
        try:
            self._consecutive_zero_prices = 0
        except Exception:
            pass
        out = self.seed_history(limit=200)
        try:
            self.update_price_from_feed()
        except Exception:
            logger.exception("update_price_from_feed crashed during start_feed")
        out["feed_running"] = True
        return out

    def _force_initialization(self) -> None:
        st = self.state
        if st.FG:
            return
        if st.price <= Decimal('0.0'):
            logger.warning("⏳ Cannot force-init: price not yet available")
            return
        logger.info("🚀 First valid tick detected. Forcing engine initialization...")
        if not st.signature:
            st.D = st.price
            st.E = st.price
        size = X_PERIOD - st.y
        if size <= 0:
            size = X_PERIOD - Y_START
        st.X_scan = st.y
        st.Y_scan = st.y
        if len(st.k) != size:
            st.k = [False] * size
            st.l = [False] * size
            st.HH = [Decimal('0.0')] * size
            st.LL = [Decimal('0.0')] * size
            st.Premium = [Decimal('0.0')] * size
            st.Discount = [Decimal('0.0')] * size
            st.Regime = ["sRange"] * size
        if len(self.ohlcv_history) >= 2:
            iH = self.ohlcv_history[-2]["high"]
            iL = self.ohlcv_history[-2]["low"]
        elif len(self.ohlcv_history) == 1:
            iH = self.ohlcv_history[-1]["high"]
            iL = self.ohlcv_history[-1]["low"]
        else:
            iH = st.price
            iL = st.price
        for j in range(st.y + 1, X_PERIOD):
            self._F(j, iH, iL)
        st.FG = True
        logger.info(f"✅ Engine initialized on first tick at price={st.price}")

    def _on_tick(self, price_data: PriceData) -> None:
        with _ENGINE_LOCK:
            self._on_tick_locked(price_data)

    def _on_tick_locked(self, price_data: PriceData) -> None:
        st = self.state
        self._tick_log_counter += 1

        if price_data.bid <= Decimal('0.0'):
            logger.warning(f"⚠️ Tick #{st.tick} with non-positive bid ({price_data.bid}). Skipping state machine.")
            return
        if price_data.ask <= Decimal('0.0'):
            logger.warning(f"⚠️ Tick #{st.tick} with non-positive ask ({price_data.ask}); repairing ask to bid ({price_data.bid}).")
            price_data.ask = price_data.bid
        elif price_data.ask < price_data.bid:
            logger.warning(f"⚠️ Tick #{st.tick} with inverted spread (bid={price_data.bid}, ask={price_data.ask}); repairing ask to bid.")
            price_data.ask = price_data.bid

        st.price = price_data.bid
        if len(self.ohlcv_history) >= 2:
            st.Price = self.ohlcv_history[-2]["close"]
            st.iPrice = self.ohlcv_history[-2]["close"]
            st.open = self.ohlcv_history[-2]["open"]
            st.iH = self.ohlcv_history[-2]["high"]
            st.iL = self.ohlcv_history[-2]["low"]
        elif len(self.ohlcv_history) == 1:
            st.Price = self.ohlcv_history[-1]["close"]
            st.iPrice = self.ohlcv_history[-1]["close"]
            st.open = self.ohlcv_history[-1]["open"]
            st.iH = self.ohlcv_history[-1]["high"]
            st.iL = self.ohlcv_history[-1]["low"]
        else:
            st.Price = price_data.close
            st.iPrice = st.price
            st.open = st.price
            st.iH = st.price
            st.iL = st.price

        if st.price <= Decimal('0.0'):
            logger.warning(f"⚠️ Tick #{st.tick} with non-positive price. Skipping state machine.")
            return

        is_now = self.ohlcv_history[-1]["timestamp"] if self.ohlcv_history else datetime.now()

        self._maintain_fvg_lines()

        if not st.FG:
            self._force_initialization()

        self._execute_trailing_stop()

        # M-2: OnPoint / OnBar / OnCall execute BEFORE the tick-log block
        # so the regime string reported by the log block reflects the
        # current tick's classification, not the previous tick's.
        self._on_point()
        st.C = self._O(st.iO, st.O, st.J, st.C, st.Cc)
        st.c = self._O(st.io, st.o, st.iJ, st.c, st.cC)
        self._on_call()
        self._J()

        if is_now != st.t:
            self._on_bar()
            st.C = self._O(st.iO, st.O, st.J, st.C, st.Cc)
            st.c = self._O(st.io, st.o, st.iJ, st.c, st.cC)

        if st.J == st.y + 1 and st.J != 2:
            self._on_stand()
            self._J()
            st.C = self._O(st.iO, st.O, st.J, st.C, st.Cc)
            st.c = self._O(st.io, st.o, st.iJ, st.c, st.cC)
            if st.iO != 2:
                if st.J >= st.iO:
                    j = MIN_PERIOD
                    st.O = j
                    idx_j = j - (st.y + 1)
                    if 0 <= idx_j < len(st.Regime):
                        if is_now != st.t:
                            if self._on_fire(j, "Stable", "tRange"):
                                self._F(j, st.iH, st.iL)
                                st.Regime[idx_j] = "tRange"
                            else:
                                st.Regime[idx_j] = "sRange"
                        else:
                            st.Regime[idx_j] = "sRange"
                else:
                    j = MIN_PERIOD + 1
                    st.O = j
                    idx_j = j - (st.y + 1)
                    if 0 <= idx_j < len(st.Regime):
                        if is_now != st.t:
                            if self._on_fire(j, "Stable", "tRange"):
                                self._F(j, st.iH, st.iL)
                                st.Regime[idx_j] = "tRange"
                            else:
                                st.Regime[idx_j] = "sRange"
                        else:
                            st.Regime[idx_j] = "sRange"
            else:
                st.O = 2
            if st.io != 2:
                if st.iJ >= st.io:
                    st.o = MIN_PERIOD
                else:
                    st.o = MIN_PERIOD + 1
            else:
                st.o = 2

        if st.J == X_PERIOD - 1:
            self._on_track()
            self._J()
            st.C = self._O(st.iO, st.O, st.J, st.C, st.Cc)
            st.c = self._O(st.io, st.o, st.iJ, st.c, st.cC)
            if st.iO != 4 * MAX_PERIOD:
                if st.J >= st.iO:
                    j = MAX_PERIOD - 1
                    st.O = j
                    idx_j = j - (st.y + 1)
                    if 0 <= idx_j < len(st.Regime):
                        if is_now != st.t:
                            if self._on_fire(j, "Stable", "tRange"):
                                self._F(j, st.iH, st.iL)
                                st.Regime[idx_j] = "tRange"
                            else:
                                st.Regime[idx_j] = "sRange"
                        else:
                            st.Regime[idx_j] = "sRange"
                else:
                    j = MAX_PERIOD
                    st.O = j
                    idx_j = j - (st.y + 1)
                    if 0 <= idx_j < len(st.Regime):
                        if is_now != st.t:
                            if self._on_fire(j, "Stable", "tRange"):
                                self._F(j, st.iH, st.iL)
                                st.Regime[idx_j] = "tRange"
                            else:
                                st.Regime[idx_j] = "sRange"
                        else:
                            st.Regime[idx_j] = "sRange"
            else:
                st.O = X_PERIOD - 1
            if st.io != 4 * MAX_PERIOD:
                if st.iJ >= st.io:
                    st.o = MAX_PERIOD - 1
                else:
                    st.o = MAX_PERIOD
            else:
                st.o = X_PERIOD - 1

        if st.Z != X_PERIOD - 1:
            h_idx = st.iZ - (st.y + 1)
            if st.Z != st.y + 1 and 0 <= h_idx < len(st.k) and st.k[h_idx]:
                st.h = st.iZ
                self._on_goe()
            else:
                h_idx = st.iz - (st.y + 1)
                if (0 <= h_idx < len(st.k) and st.k[h_idx] and st.z != st.y + 1 and st.z != X_PERIOD - 1):
                    st.h = st.iz
                    self._on_goe()
                else:
                    h_idx = st.io - (st.y + 1)
                    if (0 <= h_idx < len(st.k) and st.k[h_idx] and st.o != st.y + 1 and st.o != X_PERIOD - 1):
                        st.h = st.io
                        self._on_goe()
                    else:
                        h_idx = st.iO - (st.y + 1)
                        if (0 <= h_idx < len(st.k) and st.k[h_idx] and st.O != st.y + 1 and st.O != X_PERIOD - 1):
                            st.h = st.iO
                            self._on_goe()

        if st.W != X_PERIOD - 1:
            h_idx = st.iW - (st.y + 1)
            if st.W != st.y + 1 and 0 <= h_idx < len(st.l) and st.l[h_idx]:
                st.h = st.iW
                self._on_toe()
            else:
                h_idx = st.iw - (st.y + 1)
                if (0 <= h_idx < len(st.l) and st.l[h_idx] and st.w != st.y + 1 and st.w != X_PERIOD - 1):
                    st.h = st.iw
                    self._on_toe()
                else:
                    h_idx = st.io - (st.y + 1)
                    if (0 <= h_idx < len(st.l) and st.l[h_idx] and st.o != st.y + 1 and st.o != X_PERIOD - 1):
                        st.h = st.io
                        self._on_toe()
                    else:
                        h_idx = st.iO - (st.y + 1)
                        if (0 <= h_idx < len(st.l) and st.l[h_idx] and st.O != st.y + 1 and st.O != X_PERIOD - 1):
                            st.h = st.iO
                            self._on_toe()

        if st.GF:
            if getattr(self, "_replaying_history", False):
                # During history replay a branch reset must not wipe the
                # replay in progress. Clear the flag and keep determining.
                self._replay_saw_gf = True
                st.GF = False
            else:
                self.OnReInit()
                st.GF = False

        # M-2: tick-log block placed after all state-machine work.
        if self._tick_log_counter >= 100:
            self._tick_log_counter = 0
            idx = st.Z - (st.y + 1)
            regime = st.Regime[idx] if 0 <= idx < len(st.Regime) else "?"
            logger.info(f"⚡ Tick #{st.tick}: Price={st.price}, Signal={st.signal}, FG={st.FG}, Regime={regime}, X_scan={st.X_scan}, Y_scan={st.Y_scan}, bars={st.bar_close_count}, signals={len(st.signal_history)}, provider={st.last_provider}")

        st.tick += 1
        if st.ab != st.ba:
            st.ab = st.ba
        st.tick_tock = False
        st.t = is_now

    def _format_comment_line(self) -> str:
        st = self.state
        y = st.y
        def _k(idx):
            i = idx - (y + 1)
            return st.k[i] if 0 <= i < len(st.k) else False
        def _l(idx):
            i = idx - (y + 1)
            return st.l[i] if 0 <= i < len(st.l) else False
        line1 = f"    ^{st.iZ}:{st.Z}|{st.iz}:{st.z}={_k(st.Z)}|{_k(st.z)}                                           <! †, ‡, # — ↑(0)|↓(1): {st.prime} {st.dime}{st.mem} >"
        line2 = f"\n Lim{st.iO}:{st.O}^{_k(st.O)}_{_l(st.O)}.{st.io}:{st.o}^{_k(st.o)}_{_l(st.o)}={st.h}.{st.C}:{st.c}             <! 100%✓ >"
        line3 = f"\n    _{st.iW}:{st.W}|{st.iw}:{st.w}={_l(st.W)}|{_l(st.w)}                                                 <! Natalia Tanyatia >"
        return line1 + line2 + line3

    def _maintain_fvg_lines(self) -> None:
        st = self.state
        if st.FVG < 0:
            return
        price = st.price
        i = 0
        removed_anchors = []
        while i < len(st.BL):
            price_line = st.BL[i]
            line_type = st.BL_type[i] if i < len(st.BL_type) else "top"
            if price_line <= Decimal('0.0'):
                i += 1
                continue
            if line_type == "top" and (st.A or not st.B) and price_line <= price and st.E != Decimal('0.0'):
                logger.info(f"🔵 FVG maintenance: remove blue @ {price_line}")
                removed_anchors.append({"idx": i, "price": price_line, "type": "top"})
                st.BL.pop(i)
                if i < len(st.BL_type):
                    st.BL_type.pop(i)
                st.FVG -= 1
                continue
            if line_type == "bott" and (st.B or not st.A) and price_line >= price and st.D != Decimal('0.0'):
                logger.info(f"🔴 FVG maintenance: remove red @ {price_line}")
                removed_anchors.append({"idx": i, "price": price_line, "type": "bott"})
                st.BL.pop(i)
                if i < len(st.BL_type):
                    st.BL_type.pop(i)
                st.FVG -= 1
                continue
            i += 1
        for anchor in removed_anchors:
            _emit_toast("fvg", {
                "action": "remove",
                "type": anchor["type"],
                "price": str(anchor["price"]),
                "idx": int(anchor["idx"]),
                "tick": int(st.tick),
            })

    def update_price_from_feed(self) -> None:
        data = self.feed.get_intraday()
        if not data:
            self._consecutive_zero_prices += 1
            now = datetime.now()
            if self._last_feed_warn is None or (now - self._last_feed_warn).seconds >= 60:
                self._last_feed_warn = now
                logger.warning(f"⚠️ No data from direct feed for {self.feed.active_symbol()} (consecutive={self._consecutive_zero_prices})")
            return
        bid = data["close"]
        ask = data["close"]
        if bid <= Decimal('0.0'):
            self._consecutive_zero_prices += 1
            return
        volume = data.get("volume", Decimal('0.0'))
        timestamp = data.get("timestamp", datetime.now())
        provider = str(data.get("provider", self.feed.last_provider()))
        self._consecutive_zero_prices = 0
        self.update_price(bid, ask, volume, timestamp, provider)

    def update_price(self, bid: Decimal, ask: Decimal, volume: Decimal = Decimal('0.0'), timestamp: Optional[datetime] = None, provider: str = "") -> None:
        if timestamp is None:
            timestamp = datetime.now()
        # C-5: reject zero/negative/invalid bid at the boundary. No bar may
        # enter ohlcv_history with a placeholder price. This is the single
        # gate that keeps every bar in ohlcv_history a real observation.
        if not isinstance(bid, Decimal) or bid <= Decimal('0.0'):
            logger.warning(f"update_price rejected non-positive bid: {bid}")
            return
        if not isinstance(ask, Decimal) or ask <= Decimal('0.0'):
            logger.warning(f"update_price rejected non-positive ask: {ask}; repairing ask to bid.")
            ask = bid
        if ask < bid:
            logger.warning(f"update_price inverted spread (bid={bid}, ask={ask}); repairing ask to bid.")
            ask = bid
        if not isinstance(volume, Decimal) or volume < Decimal('0.0'):
            volume = Decimal('0.0')
        self.state.price = bid
        self.state.Price = (bid + ask) / Decimal('2.0')
        if volume > Decimal('0.0'):
            self.state.last_volume = volume
        if provider:
            self.state.last_provider = provider
        self._price_update_counter += 1
        price_data = PriceData(
            bid=bid, ask=ask, close=(bid + ask) / Decimal('2.0'),
            open=bid, high=max(bid, ask), low=min(bid, ask),
            volume=volume, timestamp=timestamp, provider=provider,
        )
        self.price_history.append(price_data)
        if len(self.price_history) > 1000:
            self.price_history = self.price_history[-1000:]

        bar_closed = False
        if self._last_price_update is None:
            bar_closed = True
        else:
            current_min = timestamp.replace(second=0, microsecond=0)
            prev_min = self._last_price_update.replace(second=0, microsecond=0)
            if current_min != prev_min:
                bar_closed = True

        if bar_closed:
            self._bar_open = True
            self._last_price_update = timestamp
            self._bar_index += 1
            self.state.bar_close_count += 1
            self.ohlcv_history.append({
                "open": price_data.open, "high": price_data.high,
                "low": price_data.low, "close": price_data.close,
                "volume": price_data.volume, "timestamp": timestamp,
                "provider": provider,
            })
            if len(self.ohlcv_history) > 200:
                self.ohlcv_history = self.ohlcv_history[-200:]
            # No re-determine here. Full determination happens at
            # seed / reset / symbol change via _replay_history_locked.
            # The live tick path (_on_point / _on_bar) already recomputes
            # every matrix column each tick, so re-populating on every
            # bar close was redundant and never determined state.
            logger.info(f"📊 BAR CLOSE #{self.state.bar_close_count} at {timestamp.isoformat()} close={price_data.close} volume={price_data.volume} provider={provider} (ohlcv={len(self.ohlcv_history)})")
        else:
            self._bar_open = False
            if self.ohlcv_history:
                last = self.ohlcv_history[-1]
                # C-5: only update if the existing bar has a real price.
                if isinstance(last.get("close"), Decimal) and last["close"] > Decimal('0.0'):
                    last["high"] = max(last["high"], price_data.high)
                    last["low"] = min(last["low"], price_data.low)
                    last["close"] = price_data.close
                    last["volume"] = last.get("volume", Decimal('0.0')) + price_data.volume
                    if provider:
                        last["provider"] = provider

        self._on_tick(price_data)

    # B-fixed: signal-alert and execution-alert methods deleted.
    # They each enqueued a duplicate toast (an "alert" toast / a second
    # "execution" toast) for an event that already had its single toast,
    # derived the alert direction from price vs signal instead of the
    # signal type, and gated on the dead alert-delivery flag. Single
    # toast path: _emit_toast("signal", ...) in _signal,
    # _emit_toast("execution", ...) in _emit_execution_toast. Push gating
    # lives in _format_push_message.

    def get_signal_status(self) -> Dict[str, Any]:
        st = self.state
        h_idx = st.h - (st.y + 1)
        m_at_h = 1 if (0 <= h_idx < len(st.k) and st.k[h_idx]) else 0
        n_at_h = 1 if (0 <= h_idx < len(st.l) and st.l[h_idx]) else 0
        m_local = st.authoritative_m
        n_local = st.authoritative_n
        condition_met = (m_local >= 12) or (n_local >= 12)
        idx = st.Z - (st.y + 1)
        regime = st.Regime[idx] if 0 <= idx < len(st.Regime) and st.Regime[idx] else "Unknown"
        return {
            "signal": float(st.signal),
            "price": float(st.price),
            "signature": st.signature,
            "KC": bool(st.KC),
            "prime": int(st.prime),
            "dime": int(st.dime),
            "mem": int(st.mem),
            "tag": int(st.tag),
            "invert": bool(st.invert),
            "safety": bool(st.safety),
            "m_count": m_local,
            "n_count": n_local,
            "m_at_h": m_at_h,
            "n_at_h": n_at_h,
            "h_bar": int(st.h),
            "condition_met": condition_met,
            "regime": regime,
            "symbol": SYMBOL,
            "tick": st.tick,
            "timestamp": datetime.now().isoformat(),
            "engine_initialized": st.FG,
            "indicator_populate_count": int(self._indicator_populate_count),
            "imbalance_fire_count": int(self._imbalance_fire_count),
            "trailing_stop_active": st.trailing_stop_active,
            "trailing_stop_price": str(st.trailing_stop_price),
            "trailing_take_profit": str(st.trailing_take_profit),
            "trailing_stop_entry": str(st.trailing_stop_entry),
            "trailing_stop_side": st.trailing_stop_side,
            "has_open_long": bool(st.has_open_long),
            "has_open_short": bool(st.has_open_short),
            "lOrder_id": int(st.lOrder_id),
            "kOrder_id": int(st.kOrder_id),
            "on_track_runs": int(st.on_track_runs),
            "on_stand_runs": int(st.on_stand_runs),
            "last_kronecker_bar": int(self._last_kronecker_bar),
            "last_kronecker_m": int(st.last_kronecker_m),
            "last_kronecker_n": int(st.last_kronecker_n),
            "last_kronecker_h": int(st.last_kronecker_h),
            "authoritative_m": int(st.authoritative_m),
            "authoritative_n": int(st.authoritative_n),
            "authoritative_h": int(st.authoritative_h),
            "X_scan": int(st.X_scan),
            "Y_scan": int(st.Y_scan),
            "S": int(st.S),
            "T": int(st.T),
            "r": int(st.r),
            "ir": int(st.ir),
            "iATR": float(st.iATR),
            "iStdDev": float(st.iStdDev),
            "iIHKk": float(st.iIHKk),
            "iIHKt": float(st.iIHKt),
            "signal_count": len(st.signal_history),
            "last_signal_at": st.last_signal_at,
            "bar_close_count": int(st.bar_close_count),
            "ohlcv_count": len(self.ohlcv_history),
            "market_m": int(st.authoritative_m),
            "market_n": int(st.authoritative_n),
            "market_imbalance": int(st.authoritative_m) - int(st.authoritative_n) - 2,
            "market_regime": "BULLISH" if (int(st.authoritative_m) - int(st.authoritative_n) - 2) > 2 else ("BEARISH" if (int(st.authoritative_m) - int(st.authoritative_n) - 2) < -2 else "NEUTRAL"),
            "A": bool(st.A),
            "B": bool(st.B),
            "C": bool(st.C),
            "c": bool(st.c),
            "tick_tock": bool(st.tick_tock),
            "Z": int(st.Z),
            "z": int(st.z),
            "O": int(st.O),
            "o": int(st.o),
            "W": int(st.W),
            "w": int(st.w),
            "I": int(st.I),
            "iI": int(st.iI),
            "J": int(st.J),
            "iJ": int(st.iJ),
            "iZ": int(st.iZ),
            "iz": int(st.iz),
            "iW": int(st.iW),
            "iw": int(st.iw),
            "iO": int(st.iO),
            "io": int(st.io),
            "lPass": str(st.lPass),
            "ilPass": str(st.ilPass),
            "kPass": str(st.kPass),
            "ikPass": str(st.ikPass),
            "comment_line": self._format_comment_line(),
            "last_provider": st.last_provider,
            "last_volume": str(st.last_volume),
            "projection_computed_at": st.projection_computed_at,
            "projection_trigger": st.projection_trigger,
            "last_inbound_message_id": st.last_inbound_message_id,
        }

    def get_regime_map(self) -> List[Dict[str, Any]]:
        st = self.state
        out = []
        for i, regime in enumerate(st.Regime):
            prem = st.Premium[i] if i < len(st.Premium) else Decimal('0.0')
            disc = st.Discount[i] if i < len(st.Discount) else Decimal('0.0')
            hh = st.HH[i] if i < len(st.HH) else Decimal('0.0')
            ll = st.LL[i] if i < len(st.LL) else Decimal('0.0')
            k_flag = st.k[i] if i < len(st.k) else False
            l_flag = st.l[i] if i < len(st.l) else False
            out.append({
                "index": i,
                "regime": regime,
                "k": bool(k_flag),
                "l": bool(l_flag),
                "premium": float(prem),
                "discount": float(disc),
                "hh": float(hh),
                "ll": float(ll),
            })
        return out

    def _iA_at(self, row_idx: int, col_idx: int) -> Optional[float]:
        # B-fixed (§5.3): indicator null contract. A cell reads as a number
        # only if _normalize() actually computed its column; otherwise None.
        # This is what keeps a fresh engine from reporting placeholder 50.0
        # readings, and keeps genuine 50.0 readings distinguishable from
        # "not yet computed" (the latter is None, the former is 50.0).
        try:
            if col_idx not in self._iA_computed_cols:
                return None
            row = self.state.iA[row_idx]
            if not (0 <= col_idx < len(row)):
                return None
            return float(row[col_idx])
        except Exception:
            return None

    def get_indicator_series(self, name: str, count: int = 80) -> List[Optional[float]]:
        st = self.state
        idx = INDICATOR_NAMES.index(name) if name in INDICATOR_NAMES else -1
        if idx < 0:
            if name == "IchimokuK":
                return [float(v) for v in st.IHKk[-count:]]
            if name == "IchimokuT":
                return [float(v) for v in st.IHKt[-count:]]
            if name == "ATR":
                return [float(v) for v in st.ATR[-count:]]
            if name == "StdDev":
                return [float(v) for v in st.StdDev[-count:]]
            return []
        row = st.iA[idx] if idx < len(st.iA) else []
        # B-fixed: map the returned slice back to absolute columns so each
        # element can be checked against _iA_computed_cols.
        start = max(0, len(row) - count)
        out: List[Optional[float]] = []
        for i, v in enumerate(row[start:]):
            col = start + i
            out.append(float(v) if col in self._iA_computed_cols else None)
        return out

    def place_order(self, side: str, lot: Decimal, sl: Decimal, tp: Decimal) -> Dict[str, Any]:
        st = self.state
        if st.price <= Decimal('0.0'):
            return {"error": "no_price"}
        if side not in ("BUY", "SELL"):
            return {"error": "invalid_side"}
        if lot <= Decimal('0.0'):
            return {"error": "invalid_lot"}
        entry = st.price
        if sl <= Decimal('0.0'):
            sl = Decimal('0.0')
        if tp <= Decimal('0.0'):
            tp = Decimal('0.0')
        ticket = self._open_order(side, entry, sl, tp, lot)
        if side == "BUY":
            st.has_open_long = True
            st.lOrder_id = ticket
            st.trailing_stop_entry = entry
            st.trailing_stop_side = "LONG"
        else:
            st.has_open_short = True
            st.kOrder_id = ticket
            st.trailing_stop_entry = entry
            st.trailing_stop_side = "SHORT"
        logger.info(f"📝 place_order: {side} #{ticket} @ {entry}, lot={lot}, sl={sl}, tp={tp}")
        self._emit_execution_toast("ManualOrder", entry, side, ticket, "manual")
        return {"ok": True, "ticket": ticket, "side": side, "entry": float(entry), "sl": float(sl), "tp": float(tp)}

    def close_order(self, ticket: int = None, all: bool = False) -> Dict[str, Any]:
        st = self.state
        closed = []
        if all:
            for o in self.orders:
                if o.closed_at is None:
                    o.closed_at = datetime.now()
                    o.close_price = st.price
                    closed.append(o.ticket)
            st.has_open_long = False
            st.has_open_short = False
            st.lOrder_id = -1
            st.kOrder_id = -1
            st.trailing_stop_active = False
            st.trailing_stop_price = Decimal('0.0')
            st.trailing_take_profit = Decimal('0.0')
            st.trailing_stop_entry = Decimal('0.0')
            st.trailing_stop_side = ""
        else:
            if ticket is None:
                return {"error": "no_ticket"}
            for o in self.orders:
                if o.ticket == ticket and o.closed_at is None:
                    o.closed_at = datetime.now()
                    o.close_price = st.price
                    closed.append(o.ticket)
                    if o.side == "BUY":
                        st.has_open_long = False
                        st.lOrder_id = -1
                    else:
                        st.has_open_short = False
                        st.kOrder_id = -1
                    break
        logger.info(f"📝 close_order: closed={closed}")
        if closed:
            # AUDIT FIX 3: manual close is the ONE producer of kind
            # "close", gated by PUSH_ON_CLOSE in _format_push_message.
            # It replaces the old execution "ManualClose" toast so a
            # manual close produces exactly one toast, of kind close.
            _emit_toast("close", {
                "ticket": int(closed[0]) if len(closed) == 1 else -1,
                "closed": [int(t) for t in closed],
                "price": str(st.price),
                "tick": int(st.tick),
            })
        return {"ok": True, "closed": closed}

    def list_orders(self) -> List[Dict[str, Any]]:
        st = self.state
        out = []
        for o in self.orders:
            if o.closed_at is not None:
                continue
            pnl = o.pnl(st.price) if st.price > Decimal('0.0') else Decimal('0.0')
            out.append({
                "ticket": o.ticket,
                "side": o.side,
                "entry": float(o.entry),
                "sl": float(o.sl),
                "tp": float(o.tp),
                "lot": float(o.lot),
                "pnl": float(pnl),
                "opened_at": o.opened_at.isoformat(),
            })
        return out

    def get_settings(self) -> Dict[str, Any]:
        st = self.state
        return {
            "max": int(MAX_PERIOD),
            "min": int(MIN_PERIOD),
            "Cc": bool(st.Cc),
            "cC": bool(st.cC),
            "Memory": int(Memory),
            "safetyOffSwitch": bool(st.safety),
            "StopLoss": str(STOP_LOSS),
            "TakeProfit": str(TAKE_PROFIT),
            "lot": str(LOT_SIZE),
            "slip": int(SLIPPAGE),
            "Commssion": str(COMMISSION),
        }

    def apply_settings(self, s: Dict[str, Any]) -> Dict[str, Any]:
        global MAX_PERIOD, MIN_PERIOD, X_PERIOD, Y_START, COMMISSION, STOP_LOSS, TAKE_PROFIT, LOT_SIZE, SLIPPAGE, Memory
        st = self.state
        with _ENGINE_LOCK:
            return self._apply_settings_locked(s)

    def _apply_settings_locked(self, s: Dict[str, Any]) -> Dict[str, Any]:
        global MAX_PERIOD, MIN_PERIOD, X_PERIOD, Y_START, COMMISSION, STOP_LOSS, TAKE_PROFIT, LOT_SIZE, SLIPPAGE, Memory
        st = self.state
        try:
            errors = []
            new_max = MAX_PERIOD
            new_min = MIN_PERIOD
            if "max" in s:
                try:
                    new_max = int(s["max"])
                except (TypeError, ValueError):
                    errors.append("max: must be an integer")
                else:
                    if new_max < MAX_PERIOD_MIN:
                        errors.append(f"max: must be >= {MAX_PERIOD_MIN}")
                    if new_max > MAX_PERIOD_MAX:
                        errors.append(f"max: must be <= {MAX_PERIOD_MAX}")
            if "min" in s:
                try:
                    new_min = int(s["min"])
                except (TypeError, ValueError):
                    errors.append("min: must be an integer")
                else:
                    if new_min < MIN_PERIOD_MIN:
                        errors.append(f"min: must be >= {MIN_PERIOD_MIN}")
                    if new_min > MIN_PERIOD_MAX:
                        errors.append(f"min: must be <= {MIN_PERIOD_MAX}")
            if new_max < new_min + MAX_MIN_GAP:
                errors.append(f"max ({new_max}) must be >= min ({new_min}) + {MAX_MIN_GAP}")
            new_sl = STOP_LOSS
            new_tp = TAKE_PROFIT
            new_lot = LOT_SIZE
            new_com = COMMISSION
            new_slip = SLIPPAGE
            if "StopLoss" in s:
                try:
                    v = Fraction.from_decimal_string(str(s["StopLoss"])).to_decimal()
                    if v < Decimal('0.0'):
                        errors.append("StopLoss: must be >= 0")
                    else:
                        new_sl = v
                except Exception as e:
                    errors.append(f"StopLoss: {e}")
            if "TakeProfit" in s:
                try:
                    v = Fraction.from_decimal_string(str(s["TakeProfit"])).to_decimal()
                    if v < Decimal('0.0'):
                        errors.append("TakeProfit: must be >= 0")
                    else:
                        new_tp = v
                except Exception as e:
                    errors.append(f"TakeProfit: {e}")
            if "lot" in s:
                try:
                    v = Fraction.from_decimal_string(str(s["lot"])).to_decimal()
                    if v <= Decimal('0.0'):
                        errors.append("lot: must be > 0")
                    else:
                        new_lot = v
                except Exception as e:
                    errors.append(f"lot: {e}")
            if "Commssion" in s:
                try:
                    v = Fraction.from_decimal_string(str(s["Commssion"])).to_decimal()
                    if v < Decimal('0.0'):
                        errors.append("Commssion: must be >= 0")
                    else:
                        new_com = v
                except Exception as e:
                    errors.append(f"Commssion: {e}")
            if "slip" in s:
                try:
                    v = int(s["slip"])
                    if v < 0:
                        errors.append("slip: must be >= 0")
                    else:
                        new_slip = v
                except (TypeError, ValueError):
                    errors.append("slip: must be an integer")
            if errors:
                logger.warning(f"apply_settings validation failed: {errors}")
                return {"error": "validation", "detail": "; ".join(errors)}
            MAX_PERIOD = new_max
            MIN_PERIOD = new_min
            X_PERIOD = MAX_PERIOD + 2
            Y_START = MIN_PERIOD - 2
            st.y = Y_START
            COMMISSION = new_com
            STOP_LOSS = new_sl
            TAKE_PROFIT = new_tp
            LOT_SIZE = new_lot
            SLIPPAGE = new_slip
            # D-11: re-freeze the commission after settings apply.
            _frozen_point = self._point_size if self._point_size > Decimal('0.0') else Decimal('0.00001')
            self._com_price_frozen = COMMISSION * _frozen_point
            if "Cc" in s: st.Cc = bool(s["Cc"])
            if "cC" in s: st.cC = bool(s["cC"])
            if "Memory" in s:
                mem_val = s["Memory"]
                if mem_val is None:
                    Memory = -1
                else:
                    try:
                        Memory = int(mem_val)
                    except (TypeError, ValueError):
                        Memory = -1
            st.mem = Memory
            if "safetyOffSwitch" in s: st.safety = bool(s["safetyOffSwitch"])
            self.OnReInit()
            logger.info(f"⚙️ Settings applied: max={MAX_PERIOD}, min={MIN_PERIOD}, Cc={st.Cc}, cC={st.cC}, mem={st.mem}, safety={st.safety}, SL={STOP_LOSS}, TP={TAKE_PROFIT}, lot={LOT_SIZE}, slip={SLIPPAGE}, com={COMMISSION}")
            return {"ok": True}
        except Exception as e:
            logger.error(f"apply_settings failed: {e}")
            return {"error": str(e)}

    def change_symbol(self, new_symbol: str) -> Dict[str, Any]:
        global SYMBOL
        with _ENGINE_LOCK:
            return self._change_symbol_locked(new_symbol)

    def _change_symbol_locked(self, new_symbol: str) -> Dict[str, Any]:
        global SYMBOL
        try:
            if not new_symbol or not isinstance(new_symbol, str):
                return {"error": "invalid_symbol", "detail": "Symbol must be a non-empty string"}
            yahoo_symbol = SYMBOL_MAP.get(new_symbol.upper(), new_symbol.upper())
            test_feed = FeedClient(yahoo_symbol)
            bid, _ = test_feed.get_current_price()
            if bid <= Decimal('0.0'):
                return {
                    "error": "no_price_for_symbol",
                    "symbol": yahoo_symbol,
                }
            prev_chat = self.state.chat_id
            prev_on_track = self.state.on_track_runs
            prev_on_stand = self.state.on_stand_runs
            prev_signals = self.state.signal_history
            prev_inbound = self.state.last_inbound_message_id
            SYMBOL = yahoo_symbol
            self.feed = FeedClient(yahoo_symbol)
            self._point_size = symbol_point(yahoo_symbol)
            # D-11: re-freeze the commission after symbol change.
            _frozen_point = self._point_size if self._point_size > Decimal('0.0') else Decimal('0.00001')
            self._com_price_frozen = COMMISSION * _frozen_point
            self.OnReInit()
            self.state.chat_id = prev_chat
            self.state.on_track_runs = prev_on_track
            self.state.on_stand_runs = prev_on_stand
            self.state.signal_history = prev_signals
            self.state.last_inbound_message_id = prev_inbound
            # FIX (200-bar determination): seed via the shared history
            # path, so a symbol change determines array + state values
            # from the new symbol's 200 bars, not just stores them.
            seed = self._seed_history_locked(limit=200)
            if not seed.get("ok"):
                logger.warning(f"⚠️ Symbol change history seed incomplete for {yahoo_symbol}: {seed.get('error')} (bars={seed.get('bars')}). Engine will initialize organically.")
            self._project_arc_length(trigger="symbol_change")
            logger.info(f"📈 Symbol changed to {yahoo_symbol} (provider={self.feed.last_provider()})")
            return {"ok": True, "symbol": yahoo_symbol, "provider": self.feed.last_provider(),
                    "bars": seed.get("bars", 0), "history_seeded": bool(seed.get("ok")),
                    "engine_initialized": bool(seed.get("engine_initialized", self.state.FG))}
        except Exception as e:
            logger.exception("change_symbol failed")
            return {"error": "change_symbol_exception", "detail": str(e), "symbol": new_symbol}

    def _project_arc_length(self, trigger: str = "manual_refresh") -> None:
        if getattr(self, "_replaying_history", False):
            return
        st = self.state
        if len(self.ohlcv_history) < min(MIN_HISTORY_WINDOW, 20):
            st.projection_path = []
            st.projection_meta = {"reason": "insufficient_history"}
            st.projection_computed_at = datetime.now().isoformat()
            st.projection_trigger = trigger
            return
        horizon = max(4, min(120, ARC_PROJECTION_HORIZON))
        price_now = st.price if st.price > Decimal('0.0') else self.ohlcv_history[-1]["close"]
        signal_now = st.signal if st.signal != Decimal('0.0') else price_now
        regime_idx = st.Z - (st.y + 1)
        regime = st.Regime[regime_idx] if 0 <= regime_idx < len(st.Regime) else "Unknown"
        projection_kind = "range"
        if regime in ("sTrend", "tTrend"):
            projection_kind = "trend"
        elif regime in ("sVolatile", "tVolatile"):
            projection_kind = "volatile"
        elif regime in ("sRange", "tRange", "Stable"):
            projection_kind = "range"
        slope = Decimal('0.0')
        if projection_kind == "trend":
            window = self.ohlcv_history[-min(10, len(self.ohlcv_history)):]
            if len(window) >= 2:
                first_close = window[0]["close"]
                last_close = window[-1]["close"]
                n_minus_1 = Decimal(len(window) - 1)
                slope = (last_close - first_close) / n_minus_1
        amplitude = Decimal('0.0')
        center = price_now
        if projection_kind == "volatile":
            prem = Decimal('0.0')
            disc = Decimal('0.0')
            for i in range(len(st.Premium) - 1, -1, -1):
                if st.Premium[i] > Decimal('0.0'):
                    prem = st.Premium[i]
                    break
            for i in range(len(st.Discount) - 1, -1, -1):
                if st.Discount[i] > Decimal('0.0'):
                    disc = st.Discount[i]
                    break
            if prem > Decimal('0.0') and disc > Decimal('0.0') and prem > disc:
                center = (prem + disc) / Decimal('2.0')
                amplitude = (prem - disc) / Decimal('2.0')
            else:
                atr_val = st.ATR[st.y] if st.y < len(st.ATR) else Decimal('0.0')
                if atr_val > Decimal('0.0'):
                    amplitude = atr_val
                    center = price_now
        damping = ARC_PROJECTION_DAMPING_D
        path: List[Dict[str, Any]] = []
        half_period_frac = PyFraction(horizon, 2)
        price_now_frac = PyFraction(str(price_now))
        signal_now_frac = PyFraction(str(signal_now))
        center_frac = PyFraction(str(center))
        amplitude_frac = PyFraction(str(amplitude))
        slope_frac = PyFraction(str(slope))
        damping_frac = PyFraction(str(damping))
        delta_frac = price_now_frac - signal_now_frac
        for k in range(1, horizon + 1):
            if projection_kind == "trend":
                future_price_frac = price_now_frac + slope_frac * PyFraction(k, 1)
            elif projection_kind == "volatile":
                ratio_frac = PyFraction(k, horizon)
                omega_t_frac = PyFraction(2) * _PI_FRAC * ratio_frac
                cos_frac = self._rational_cos(omega_t_frac)
                decay_frac = damping_frac ** k
                future_price_frac = center_frac + amplitude_frac * cos_frac * decay_frac
            else:
                ratio_frac = PyFraction(k, 1) / half_period_frac
                omega_t_frac = _PI_FRAC * ratio_frac
                cos_frac = self._rational_cos(omega_t_frac)
                future_price_frac = signal_now_frac + delta_frac * cos_frac
            future_price_d = Decimal(future_price_frac.numerator) / Decimal(future_price_frac.denominator)
            path.append({
                "step": k,
                "price": str(future_price_d.quantize(Decimal('0.00001'))),
                "t": float(k),
            })
        st.projection_path = path
        st.projection_meta = {
            "kind": projection_kind,
            "horizon": horizon,
            "price_now": str(price_now),
            "signal_now": str(signal_now),
            "regime": regime,
            "slope": str(slope),
            "amplitude": str(amplitude),
            "center": str(center),
            "damping": str(damping),
            "provider": st.last_provider,
        }
        st.projection_computed_at = datetime.now().isoformat()
        st.projection_trigger = trigger
        logger.info(f"🌌 Projection recomputed (trigger={trigger}, kind={projection_kind}, horizon={horizon})")

    @staticmethod
    def _rational_cos(x) -> PyFraction:
        """A-m1: 15-digit Taylor series cosine with π = _PI_FRAC
        (3141592653589793/1000000000000000). The argument is reduced
        modulo 2π exactly, then the Taylor expansion is summed to 40
        terms or until the term underflows to zero. The result is an
        exact PyFraction; the caller converts to Decimal only at the
        final quantization step."""
        if isinstance(x, PyFraction):
            x_frac = x
        elif isinstance(x, Decimal):
            if x == Decimal('0.0'):
                return PyFraction(1, 1)
            sign_x = -1 if x < Decimal('0.0') else 1
            ax = x if sign_x > 0 else -x
            _sign_t, digits, exp = ax.as_tuple()
            if not isinstance(exp, int):
                return PyFraction(1, 1)
            int_val = 0
            for d in digits:
                int_val = int_val * 10 + d
            if exp < 0:
                x_frac = PyFraction(int_val, 10 ** (-exp))
            else:
                x_frac = PyFraction(int_val * (10 ** exp), 1)
            if sign_x < 0:
                x_frac = -x_frac
        elif isinstance(x, int):
            x_frac = PyFraction(x, 1)
        else:
            x_frac = PyFraction(str(x))
        two_pi_frac = PyFraction(2) * _PI_FRAC
        n_periods = int(x_frac / two_pi_frac)
        x_reduced = x_frac - two_pi_frac * n_periods
        pi_frac = _PI_FRAC
        if x_reduced > pi_frac:
            x_reduced = x_reduced - two_pi_frac
        elif x_reduced < -pi_frac:
            x_reduced = x_reduced + two_pi_frac
        x2 = x_reduced * x_reduced
        term = PyFraction(1, 1)
        result = PyFraction(1, 1)
        sign = -1
        for n in range(1, 40):
            denom = PyFraction((2 * n - 1) * (2 * n), 1)
            term = term * x2 / denom
            result = result + PyFraction(sign, 1) * term
            sign = -sign
            if term == PyFraction(0, 1):
                break
        return result

    def get_projection(self) -> Dict[str, Any]:
        st = self.state
        if not st.projection_path:
            self._project_arc_length(trigger="manual_refresh")
        return {
            "symbol": SYMBOL,
            "path": st.projection_path,
            "meta": st.projection_meta,
            "computed_at": st.projection_computed_at,
            "current_price": str(st.price),
            "signal_level": str(st.signal),
            "regime": st.projection_meta.get("regime") if st.projection_meta else "Unknown",
            "trigger": st.projection_trigger,
        }



# --- Single dashboard helpers (removes 11x `import dashboard` duplication) ---
def _dashboard_module():
    try:
        import dashboard as _dm
        return _dm
    except Exception:
        return None

def _dashboard_paused() -> bool:
    dm = _dashboard_module()
    try:
        return bool(getattr(dm, "PAUSED", {}).get("paused", False)) if dm is not None else False
    except Exception:
        return False

def _set_dashboard_paused(v: bool) -> None:
    dm = _dashboard_module()
    if dm is not None:
        try:
            dm.PAUSED["paused"] = bool(v)
        except Exception:
            pass

def _dashboard_manual_fvg():
    dm = _dashboard_module()
    try:
        return list(getattr(dm, "MANUAL_FVG", []) or [])
    except Exception:
        return []


def _merged_fvg_list(eng):
    """Merged FVG list in GET /fvg order: engine anchors, then manual.

    Used by fvg_add / fvg_clear so both paths return the same shape the
    dashboard returns, instead of the manual-only list (which made a
    non-empty engine list look empty after fvg_clear).
    """
    out = []
    try:
        if eng is not None:
            st = eng.state
            for i, p in enumerate(list(getattr(st, "BL", []) or [])):
                t = st.BL_type[i] if i < len(getattr(st, "BL_type", []) or []) else "top"
                out.append({"price": str(p), "type": str(t), "source": "engine", "idx": i})
    except Exception:
        pass
    try:
        out.extend(_dashboard_manual_fvg())
    except Exception:
        pass
    return out


def _clear_engine_fvg_anchors(eng):
    """Remove every engine FVG anchor: BL / BL_type cleared, FVG reset to
    -1 (its empty value) and bL reset to the empty placeholder. Mirrors
    what _maintain_fvg_lines() does per popped anchor (BL.pop +
    BL_type.pop + FVG -= 1), applied to the whole list."""
    try:
        if eng is None:
            return
        st = eng.state
        st.BL.clear()
        st.BL_type.clear()
        st.FVG = -1
        st.bL = "   "
    except Exception:
        pass

def _dashboard_engine():
    dm = _dashboard_module()
    try:
        return getattr(dm, "ENGINE", None) if dm is not None else None
    except Exception:
        return None

# ============================================================================
# BOT RELAY - getUpdates POLLING + SHARED CONTROL HANDLER (P0)
# Single handler for both input paths:
#   Path A: dashboard -> _execute_control(..., source="dashboard")
#   Path B: Telegram  -> _bot_handle_text() / callback / web_app_data
#                      -> _execute_control(..., source="bot"/"bot_callback"/"bot_webapp")
# Only the bound chat (TELEGRAM_CHAT_ID) is accepted for bot input.
# ============================================================================
_BOT_OFFSET = 0
_BOT_LOG = deque(maxlen=100)
_BOT_LOG_LOCK = threading.Lock()
_BOT_POLL_THREAD = None
_BOT_POLL_RUNNING = False

def _bot_log(source: str, text: str, result: Any = None) -> None:
    entry = {"ts": datetime.now().isoformat(timespec="seconds"), "source": str(source), "text": str(text)[:500], "result": str(result)[:500] if result is not None else ""}
    with _BOT_LOG_LOCK:
        _BOT_LOG.append(entry)

def _bot_bound_chat_id() -> str:
    return str(_ACTIVE_CHAT or TELEGRAM_CHAT_ID_ENV or os.getenv("TELEGRAM_CHAT_ID", "") or "").strip()

def _bot_is_bound_chat(chat_id: Any) -> bool:
    bound = _bot_bound_chat_id()
    if not bound:
        return False
    return str(chat_id).strip() == bound

def _parse_decimal(v: Any, default: str = "0") -> Decimal:
    try:
        if v is None or str(v).strip() == "":
            return Decimal(str(default))
        return Decimal(str(v))
    except Exception:
        return Decimal(str(default))

def _bot_welcome_text(eng: Any = None) -> str:
    """Full welcome / help text - the original ``AEI_Bot.start()`` message,
    updated for the single-repo command set.

    ``/help`` and ``/start`` both return this. It is built from the live
    engine when one is available, and still lists every command when the
    engine has not started yet, so ``/help`` never answers "engine not
    started" (that was one of the ways ``/help`` looked unresponsive).
    """
    feed_status = "⏸️ Paused" if _dashboard_paused() else "✅ Active"
    engine_status = "𝒜₄ Waiting for data"
    bar_closes = 0
    signals = 0
    provider = "—"
    volume = "0"
    if eng is not None:
        try:
            st = eng.state
            engine_status = "𝒜₃ Initialized" if st.FG else "𝒜₄ Waiting for data"
            bar_closes = int(st.bar_close_count)
            signals = len(st.signal_history)
            provider = str(st.last_provider or "—")
            volume = str(st.last_volume)
        except Exception:
            pass
    return (
        "🔷 *ÆEA Quantum-Financial Topology Bot*\n"
        "Welcome to @UpscaleTradeBot. This bot implements the Non-Hermitian\n"
        "Stochastic Geometry of Supply-Demand Imbalance.\n\n"
        "📊 *Available Commands:*\n"
        "`/start` / `/help` - Show this message\n"
        "`/status` - Current market state & regime\n"
        "`/regime` - Detailed regime classification\n"
        "`/signal` - Current trading signal\n"
        "`/indicators` - 13D Hilbert Space projection\n"
        "`/fvg` - Fair Value Gap tracking\n"
        "`/chart` - Recent signals summary\n"
        "`/projection` - Arc-length future price projection\n"
        "`/diagnostics` - Full engine diagnostic snapshot\n"
        "`/reset` - Reset topological branch (history preserved)\n"
        "`/start_feed` - Re-seed 200 bars + resume feed\n"
        "`/stop_feed` - Pause the feed\n"
        "`/symbol <PAIR>` - Change trading symbol\n"
        "`/pause` - Pause the feed\n"
        "`/resume` - Resume the feed\n"
        "`/orders` - List open simulated orders\n"
        "`/order BUY|SELL [lot] [sl] [tp]` - Place simulated order\n"
        "`/close <ticket|all>` - Close simulated order(s)\n"
        "`/settings` - Show settings\n"
        "`/test_push` - Send a test push\n"
        "`/info` - Ticker information\n"
        "`/probe` - Feed diagnostics\n"
        "`/webapp` - Dashboard / Mini App link\n"
        "`/whoami` - Show your Telegram ids + bound chat\n\n"
        f"*Current Symbol:* `{SYMBOL}`\n"
        f"🔄 *Feed Status:* {feed_status}\n"
        f"🧠 *Engine Status:* {engine_status}\n"
        f"📊 *Bar Closes:* {bar_closes}  |  *Signals:* {signals}\n"
        f"📡 *Provider:* `{provider}`  |  *Volume:* `{volume}`\n"
        "💎 Natalia Tanyatia"
    )


def _execute_control(action: str, params: Optional[Dict[str, Any]] = None, source: str = "dashboard", engine: Any = None) -> Dict[str, Any]:
    """Shared control handler. Dashboard and Telegram both go through here."""
    params = dict(params or {})
    action = str(action or "").strip().lower()
    _bot_log(source, f"{action} {params}")
    def _at(arr, i, default="0"):
        try:
            return str(arr[i]) if 0 <= i < len(arr) else default
        except Exception:
            return default
    def _symbol_no_arg(eng_inner):
        supported = list(SYMBOL_MAP.keys())[:10]
        return {"ok": True, "symbol": SYMBOL, "current": SYMBOL, "no_arg": True,
                "price": str(getattr(eng_inner.state, "price", "")) if eng_inner is not None else "",
                "provider": str(getattr(eng_inner.state, "last_provider", "")) if eng_inner is not None else "",
                "bars": len(getattr(eng_inner, "ohlcv_history", [])) if eng_inner is not None else 0,
                "supported": supported, "supported_count": len(SYMBOL_MAP), "simulated": True}
    eng = engine
    if eng is None:
        eng = _dashboard_engine()
    # Actions that do not need the engine
    if action == "pause":
        _set_dashboard_paused(True)
        return {"ok": True, "paused": True, "simulated": True}
    if action == "resume":
        _set_dashboard_paused(False)
        return {"ok": True, "paused": False, "simulated": True}
    if action in ("help", "/help", "start", "/start"):
        # FIX (bot unresponsive): /help and /start return the full original
        # welcome text, and they work even when the engine has not started
        # yet. The old one-line help string is gone.
        return {"ok": True, "help": _bot_welcome_text(eng), "simulated": True}
    if action == "whoami":
        # Original /whoami, adapted: the single-repo gate is the BOUND
        # CHAT, not a user allowlist. chat_id/user_id arrive in params
        # when the call came from the bot relay; the dashboard passes
        # neither, so it reports the bound chat.
        bound = _bot_bound_chat_id()
        chat_id = params.get("_chat_id") if params.get("_chat_id") is not None else bound
        user_id = params.get("_user_id")
        return {"ok": True, "whoami": True, "chat_id": str(chat_id) if chat_id is not None else "",
                "user_id": str(user_id) if user_id is not None else "",
                "bound_chat_id": bound,
                "is_bound_chat": bool(bound) and str(chat_id).strip() == bound,
                "gate": "bound_chat_only", "simulated": True}
    if action == "status":
        if eng is None:
            return {"ok": True, "simulated": True, "engine": "not_started"}
        try:
            st = eng.get_signal_status()
        except Exception as e:
            st = {"error": str(e)}
        try:
            orders = eng.list_orders()
        except Exception:
            orders = []
        try:
            settings = eng.get_settings()
        except Exception:
            settings = {}
        paused = _dashboard_paused()
        return {"ok": True, "simulated": True, "symbol": SYMBOL, "price": str(getattr(eng.state, "price", "")), "paused": paused, "signal_status": st, "orders": orders, "settings": settings}
    if eng is None:
        if action == "symbol" and not str(params.get("symbol") or params.get("sym") or "").strip():
            return _symbol_no_arg(None)
        if action in ("fvg_add", "fvg_clear", "health"):
            pass  # handled below without engine
        else:
            return {"error": "engine not started", "simulated": True}
    try:
        if action == "symbol":
            sym = str(params.get("symbol") or params.get("sym") or "").strip().upper()
            if not sym:
                # Original /symbol with no argument - NOT an error.
                return _symbol_no_arg(eng)
            out = eng.change_symbol(sym)
            if isinstance(out, dict):
                out["simulated"] = True
            return out
        if action == "projection":
            eng._project_arc_length(trigger=params.get("trigger") or "manual_refresh")
            out = eng.get_projection()
            if isinstance(out, dict):
                out["simulated"] = True
            return out
        if action == "test_push":
            _emit_toast("signal", {"type": "BUY", "price": str(eng.state.price), "m": 0, "n": 0, "h": 0, "regime": "test", "tick": eng.state.tick})
            return {"ok": True, "detail": "test push queued (check Telegram) - SIMULATED", "simulated": True}
        if action == "order":
            side = str(params.get("side") or params.get("direction") or "BUY").strip().upper()
            lot = _parse_decimal(params.get("lot", "0.01"), "0.01")
            sl = _parse_decimal(params.get("sl", "0"), "0")
            tp = _parse_decimal(params.get("tp", "0"), "0")
            out = eng.place_order(side, lot, sl, tp)
            if isinstance(out, dict):
                out["simulated"] = True
                out["note"] = "SIMULATED - instant fill at last price, no broker"
            return out
        if action == "close":
            ticket_raw = params.get("ticket", params.get("id", params.get("close", "")))
            if str(ticket_raw).strip().lower() in ("all", "ALL", "*"):
                out = eng.close_order(all=True)
            else:
                try:
                    ticket = int(str(ticket_raw).strip())
                except Exception:
                    return {"error": "ticket_required - use /close <ticket|all>", "simulated": True}
                out = eng.close_order(ticket=ticket)
            if isinstance(out, dict):
                out["simulated"] = True
            return out
        if action == "orders":
            return {"ok": True, "orders": eng.list_orders(), "simulated": True}
        if action == "settings":
            return {"ok": True, "settings": eng.get_settings(), "simulated": True}
        if action == "regime":
            # Original /regime.
            st = eng.state
            ss = eng.get_signal_status()
            idx = st.Z - (st.y + 1)
            return {"ok": True, "regime": ss.get("regime"), "premium": _at(st.Premium, idx),
                    "discount": _at(st.Discount, idx), "hh": _at(st.HH, idx), "ll": _at(st.LL, idx),
                    "m_count": ss.get("m_count"), "n_count": ss.get("n_count"),
                    "condition_met": ss.get("condition_met"), "simulated": True}
        if action == "signal":
            # Original /signal.
            ss = eng.get_signal_status()
            return {"ok": True, "signal": ss.get("signal"), "price": ss.get("price"),
                    "m_count": ss.get("m_count"), "n_count": ss.get("n_count"),
                    "m_at_h": ss.get("m_at_h"), "n_at_h": ss.get("n_at_h"), "h_bar": ss.get("h_bar"),
                    "condition_met": ss.get("condition_met"), "KC": ss.get("KC"),
                    "prime": ss.get("prime"), "dime": ss.get("dime"), "tick": ss.get("tick"),
                    "trailing_stop_active": ss.get("trailing_stop_active"),
                    "last_kronecker_bar": ss.get("last_kronecker_bar"), "simulated": True}
        if action == "indicators":
            # Original /indicators: the 13D Hilbert-space projection at the
            # current Z column of iA.
            st = eng.state
            idx = st.Z - (st.y + 1)
            # B-fixed (§5.3): values are numbers for computed columns,
            # None for uncomputed ones — never a placeholder 50.0.
            values = []
            for i in range(13):
                values.append(eng._iA_at(i, idx))
            return {"ok": True, "values": values, "names": list(INDICATOR_NAMES_CS),
                    "iATR": float(st.iATR), "iStdDev": float(st.iStdDev),
                    "iIHKk": float(st.iIHKk), "iIHKt": float(st.iIHKt), "simulated": True}
        if action == "fvg":
            # Original /fvg: engine anchors + manual dashboard FVG lines.
            st = eng.state
            idx = st.Z - (st.y + 1)
            manual = _dashboard_manual_fvg()
            return {"ok": True, "fvg_count": int(st.FVG) + 1, "price": str(st.price),
                    "last_fvg": str(st.bL or ""), "premium": _at(st.Premium, idx),
                    "discount": _at(st.Discount, idx), "hh": _at(st.HH, idx), "ll": _at(st.LL, idx),
                    "manual": manual, "simulated": True}
        if action == "chart":
            # Original /chart: recent signals summary + counts.
            st = eng.state
            recent = list(getattr(st, "signal_history", []) or [])[-5:]
            return {"ok": True, "recent": recent, "symbol": SYMBOL,
                    "bar_close_count": int(st.bar_close_count),
                    "ohlcv_count": len(getattr(eng, "ohlcv_history", [])),
                    "signal_count": len(getattr(st, "signal_history", [])),
                    "last_signal_at": st.last_signal_at, "simulated": True}
        if action == "diagnostics":
            # Original /diagnostics: full signal-status snapshot.
            ss = eng.get_signal_status()
            ss["simulated"] = True
            ss["ok"] = True
            return ss
        if action == "reset":
            # Original /reset: OnReInit + re-determine from the PRESERVED
            # history bars (no re-download), then re-project.
            prev_on_track = eng.state.on_track_runs
            prev_on_stand = eng.state.on_stand_runs
            prev_signals = len(eng.state.signal_history)
            prev_m = eng.state.authoritative_m
            prev_n = eng.state.authoritative_n
            redet = eng._redetermine_from_history_locked(trigger="reset")
            return {"ok": True, "reset": True, "bars": redet.get("bars", 0),
                    "engine_initialized": bool(eng.state.FG),
                    "tick": int(eng.state.tick), "on_track_runs": prev_on_track,
                    "on_stand_runs": prev_on_stand, "signal_count": prev_signals,
                    "prev_m": prev_m, "prev_n": prev_n, "simulated": True}
        if action == "start_feed":
            # Original /start_feed, single-repo form: seed 200 bars,
            # determine array/state values, take one live tick, resume.
            out = eng.start_feed()
            out["simulated"] = True
            return out
        if action == "stop_feed":
            # Original /stop_feed: pause the feed loop. The main loop
            # honours dashboard.PAUSED, so this is the same flag /pause
            # sets (kept as its own action for original parity).
            _set_dashboard_paused(True)
            return {"ok": True, "feed_running": False, "paused": True, "simulated": True}
        if action == "probe":
            # Original /probe, single-repo form: FeedClient.probe() has
            # no relay fields (there is no relay any more), so report the
            # direct-feed probe as-is.
            try:
                info = eng.feed.probe()
            except Exception as e:
                info = {"error": str(e)}
            info = dict(info or {})
            info["ok"] = True
            info["simulated"] = True
            return info
        if action == "info":
            # Original /info.
            try:
                info = eng.feed.get_info()
            except Exception:
                info = {"name": SYMBOL}
            return {"ok": True, "symbol": SYMBOL, "name": info.get("name", SYMBOL),
                    "currency": info.get("currency", "USD"),
                    "provider": str(getattr(eng.state, "last_provider", "") or ""),
                    "volume": str(getattr(eng.state, "last_volume", "0")),
                    "price": str(getattr(eng.state, "price", "")), "simulated": True}
        if action in ("webapp", "webgui", "mini"):
            # Original /webapp /webgui: in the single-repo rendition the
            # dashboard IS the Mini App / web GUI. There is no tunnel, so
            # report the loopback + Cloud Shell preview forms.
            port = str(os.getenv("DASHBOARD_PORT", "8080"))
            return {"ok": True, "dashboard_port": port,
                    "local_url": f"http://127.0.0.1:{port}/",
                    "preview_hint": f"Cloud Shell: Web Preview -> Preview on port {port}",
                    "simulated": True}
        if action in ("apply_settings", "apply-settings", "set_settings"):
            raw = {k: v for k, v in params.items() if k not in ("action", "token", "source")}
            # Map dashboard-friendly keys to engine keys
            mapping = {"stoploss": "StopLoss", "stop_loss": "StopLoss", "takeprofit": "TakeProfit", "take_profit": "TakeProfit", "lot": "lot", "max": "max", "min": "min", "slip": "slip", "commission": "Commssion"}
            norm: Dict[str, Any] = {}
            for k, v in raw.items():
                norm[mapping.get(str(k).lower(), k)] = v
            # Engine expects StopLoss/TakeProfit/lot as strings/Decimals - pass through
            out = eng.apply_settings(norm)
            if isinstance(out, dict):
                out["simulated"] = True
            return out
        if action == "fvg_add":
            # Dashboard File 1 handles fvg_add locally; this makes the same
            # action work via bot JSON relay {"action":"fvg_add","price":"..."}.
            price = str(params.get("price", "")).strip()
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
            typ = str(params.get("type", "top")).strip().lower()
            typ = "bott" if typ in ("bott", "bottom") else "top"
            dm = _dashboard_module()
            if dm is not None:
                try:
                    dm.MANUAL_FVG.append({"price": price, "type": typ, "source": "manual", "idx": len(dm.MANUAL_FVG)})
                except Exception as e:
                    return {"error": str(e), "simulated": True}
            merged = _merged_fvg_list(eng)
            return {"ok": True, "fvg": merged, "fvgs": merged, "simulated": True}
        if action == "fvg_clear":
            # POST-AUDIT FIX: clear BOTH lists. The old code cleared the
            # manual list only, left every engine anchor in BL, and still
            # returned fvg: [] - a list that claimed empty while anchors
            # remained. Engine anchors are cleared the same way
            # _maintain_fvg_lines() removes them, and the merged list is
            # returned so callers see the true (now empty) state.
            dm = _dashboard_module()
            if dm is not None:
                try:
                    dm.MANUAL_FVG.clear()
                except Exception:
                    pass
            _clear_engine_fvg_anchors(eng)
            merged = _merged_fvg_list(eng)
            return {"ok": True, "fvg": merged, "fvgs": merged, "simulated": True}
        if action == "health":
            try:
                ss = eng.get_signal_status() if eng is not None else {}
            except Exception:
                ss = {}
            return {"ok": True, "simulated": True, "symbol": SYMBOL, "ohlcv_count": int(ss.get("ohlcv_count", 0)), "signal_count": int(ss.get("signal_count", 0)), "bar_close_count": int(ss.get("bar_close_count", 0)), "engine_initialized": bool(ss.get("engine_initialized", False)), "provider": str(ss.get("last_provider", ""))}
        if action == "rebuild_yf":
            # _BOT_SPLIT_TAILS maps /rebuild yf -> rebuild_yf, but no handler
            # existed, so it fell through to unknown_action. Single-repo has
            # no Yahoo rebuild step (Yahoo is a direct fallback); report that
            # instead of pretending the command does not exist.
            return {"ok": True, "detail": "rebuild_yf not needed in single-repo: Yahoo is a direct feed fallback, no rebuild step.", "simulated": True}
        return {"error": "unknown_action", "action": action, "simulated": True}
    except Exception as e:
        logger.exception(f"_execute_control {action} failed")
        return {"error": str(e), "action": action, "simulated": True}

def _bot_format_result(action: str, out: Dict[str, Any]) -> str:
    if not isinstance(out, dict):
        return f"SIMULATED: {out}"
    if out.get("error"):
        if action == "symbol":
            # Original /symbol failure text, with the cryptic feed error
            # translated: a failed price check usually means the feed is
            # down, not that the symbol is wrong.
            err = out.get("error") or ""
            detail = out.get("detail") or ""
            if err == "no_price_for_symbol":
                return ("❌ No live price for that symbol right now - the feed is "
                        "unreachable or the symbol is unknown. Check /probe, then try again.")
            return f"❌ Error: {detail or err}"
        return f"SIMULATED - error: {out.get('error')} ({out.get('detail','')})"
    if action == "status":
        ss = out.get("signal_status") or {}
        return (f"📊 *AE EA status - SIMULATED*\n*Symbol:* `{out.get('symbol')}`\n*Price:* `{out.get('price')}`\n"
                f"*Regime:* {ss.get('regime','-')}\n*m/n:* {ss.get('m_count','-')}/{ss.get('n_count','-')} @ h={ss.get('h_bar','-')}\n"
                f"*Signal:* `{ss.get('signal','-')}`\n*Paused:* {out.get('paused')}\n*Open orders:* {len(out.get('orders') or [])}")
    if action == "orders":
        orders = out.get("orders") or []
        if not orders:
            return "📋 *Open orders - SIMULATED*\nNo open simulated orders."
        lines = ["📋 *Open orders - SIMULATED*"]
        for o in orders:
            lines.append(f"#{o.get('ticket')} {o.get('side')} lot={o.get('lot')} entry={o.get('entry')} sl={o.get('sl')} tp={o.get('tp')} pnl={o.get('pnl')}")
        return "\n".join(lines)
    if action == "settings":
        return f"⚙️ *Settings - SIMULATED*\n```\n{json.dumps(out.get('settings') or {}, indent=2, default=str)}\n```"
    if action == "order":
        return f"📝 *Order placed - SIMULATED*\n*Ticket:* #{out.get('ticket')}\n*Side:* {out.get('side')}\n*Entry:* `{out.get('entry')}`\n*SL:* {out.get('sl')} *TP:* {out.get('tp')}\nNo broker - instant fill at last price."
    if action == "close":
        return f"✂️ *Close - SIMULATED*\nClosed: {out.get('closed')}"
    if action == "projection":
        meta = out.get("meta") or {}
        path = out.get("path") or []
        end = path[-1].get("price") if path else "-"
        return f"🔮 *Projection - SIMULATED*\n*Kind:* {meta.get('kind','-')} *Horizon:* {meta.get('horizon','-')}\n*Price now:* `{out.get('current_price')}`\n*Path end:* `{end}`\n*Trigger:* {out.get('trigger')}"
    if action in ("help", "start"):
        return out.get("help", "Send /help")
    if action == "symbol":
        if out.get("no_arg"):
            # Original bare-/symbol reply.
            supported = ", ".join(str(s) for s in (out.get("supported") or []))
            return (f"📈 *Current Symbol:* `{out.get('current')}`\n"
                    "Use `/symbol <PAIR>` to change.\n"
                    "Example: `/symbol GRAM-USD` or `/symbol TONUSDT` or `/symbol AAPL`\n\n"
                    f"*Supported Symbols:*\n{supported}\n(and {out.get('supported_count', 0) - len(out.get('supported') or [])} more)")
        # Original successful-change reply, plus the seeded-bar count.
        return (f"✅ *Symbol changed*\n"
                f"📈 *New Symbol:* `{out.get('symbol')}`\n"
                f"🛰️ *Provider:* `{out.get('provider') or '—'}`\n"
                f"📊 *History seeded:* {out.get('bars', 0)} bars"
                f" ({'determined' if out.get('history_seeded') else 'organic fallback'})\n"
                f"🧠 *Engine reinitialized*\n"
                f"🌌 *𝒫_arc seeded for the new symbol*")
    if action == "pause":
        return "⏸️ *Feed paused - SIMULATED*\nThe main loop will skip feed iterations until /resume."
    if action in ("resume",):
        return "▶️ *Feed resumed - SIMULATED*\nThe main loop is polling the feed again."
    if action == "stop_feed":
        return "⏹️ *Price feed stopped*\nSend /start_feed or /resume to start it again."
    if action == "test_push":
        return f"📣 *Test push - SIMULATED*\n{out.get('detail', 'test push queued')}"
    if action == "regime":
        return ("📊 *ℛ_regime Classification*\n"
                f"🔹 *Current ℛ_regime:* {out.get('regime')}\n"
                f"🔹 *Π^(>θ):* {out.get('premium')}\n"
                f"🔸 *Π^(<θ):* {out.get('discount')}\n"
                f"📈 *HH:* {out.get('hh')}\n"
                f"📉 *LL:* {out.get('ll')}\n"
                f"🟢 *Local m:* {out.get('m_count')}\n"
                f"🔴 *Local n:* {out.get('n_count')}\n"
                f"⚖️ *Imbalance Condition:* {'✅ 𝒜₃' if out.get('condition_met') else '⏳ 𝒜₄'}")
    if action == "signal":
        price = out.get("price") or 0
        signal = out.get("signal") or 0
        try:
            if float(signal) == 0:
                direction, confidence = "⊙", "N/A"
            elif float(price) > float(signal):
                direction = "↟"
                confidence = f"{((float(price) - float(signal)) / float(signal) * 100):.2f}%" if float(signal) else "0%"
            else:
                direction = "↡"
                confidence = f"{((float(signal) - float(price)) / float(signal) * 100):.2f}%" if float(signal) else "0%"
        except Exception:
            direction, confidence = "⊙", "N/A"
        return ("🎯 *Trading Signal*\n"
                f"📊 *𝒮_Direction:* {direction}\n"
                f"📈 *Confidence:* {confidence}\n"
                f"🎯 *𝒮_Signal_Level:* {signal}\n"
                f"💰 *Current Price:* {price}\n"
                f"⚖️ *Imbalance @ h={out.get('h_bar')}:* m={out.get('m_at_h')}, n={out.get('n_at_h')}\n"
                f"⚖️ *Local m/n:* {out.get('m_count')}/{out.get('n_count')}\n"
                f"✅ *δ(m-n-2)=1:* {'✅ 𝒜₃' if out.get('condition_met') else '❌ 𝒜₄'}\n"
                f"🔀 *𝒦 State:* {out.get('KC')}\n"
                f"🔢 *π:* {out.get('prime')}  |  *δ_dime:* {out.get('dime')}\n"
                f"🔄 *Tick Count:* {out.get('tick')}\n"
                f"📈 *𝒯_trail:* {out.get('trailing_stop_active')}\n"
                f"🎯 *Last δ_bar:* {out.get('last_kronecker_bar')}")
    if action == "indicators":
        lines = ["📊 *13D ℋ_Projection*\n"]
        names = out.get("names") or []
        values = out.get("values") or []
        for i, name in enumerate(names):
            # B-fixed (§5.3): None means "not yet computed" — show WAITING,
            # never a placeholder 50.0 bar.
            raw = values[i] if i < len(values) else None
            if raw is None:
                lines.append(f"`{name:8}`    —   (WAITING)")
                continue
            val = float(raw)
            bar_len = min(max(int(val) // 10, 0), 10)
            bar = "█" * bar_len + "░" * (10 - bar_len)
            lines.append(f"`{name:8}` {val:6.1f} ({bar})")
        lines.append(f"\n*iATR:* {out.get('iATR')}  *iStdDev:* {out.get('iStdDev')}")
        lines.append(f"*iIHKk:* {out.get('iIHKk')}  *iIHKt:* {out.get('iIHKt')}")
        return "\n".join(lines)
    if action == "fvg":
        lines = ["📐 *Fair Value Gap Tracking*",
                 f"📊 *ℱ_VG Count:* {out.get('fvg_count')}",
                 f"💰 *Current Price:* {out.get('price')}",
                 f"📉 *Last ℱ_VG:* {out.get('last_fvg') or '—'}\n",
                 "*Topological Anchors:*",
                 f"  🔷 *Π^(>θ):* {out.get('premium')}",
                 f"  🔶 *Π^(<θ):* {out.get('discount')}",
                 f"  📈 *HH:* {out.get('hh')}",
                 f"  📉 *LL:* {out.get('ll')}"]
        manual = out.get("manual") or []
        if manual:
            lines.append("\n📐 *Manual ℱ_VG (dashboard):*")
            for f in manual[-8:]:
                mark = "▲" if str(f.get("type")) == "top" else "▼"
                lines.append(f"  {mark} {f.get('price')} idx={f.get('idx')}")
        return "\n".join(lines)
    if action == "chart":
        lines = ["📊 *Recent Signals*\n"]
        recent = out.get("recent") or []
        if recent:
            for sig in recent:
                arrow = "↟" if sig.get("type") == "BUY" else ("↡" if sig.get("type") == "SELL" else "⊙")
                lines.append(f"{arrow} {sig.get('type')} @ {sig.get('price')} ({sig.get('regime')})")
        else:
            lines.append("No signals yet.")
        lines.append(f"\n📈 *Symbol:* {out.get('symbol')}")
        lines.append(f"📊 *Bar Closes:* {out.get('bar_close_count')}")
        lines.append(f"📈 *OHLCV Bars:* {out.get('ohlcv_count')}")
        lines.append(f"🎯 *Total Signals Recorded:* {out.get('signal_count')}")
        lines.append(f"🕐 *Last Signal:* {out.get('last_signal_at') or 'never'}")
        return "\n".join(lines)
    if action == "diagnostics":
        return ("🔬 *Engine Diagnostics*\n"
                f"🔄 *Tick:* {out.get('tick')}\n"
                f"🧮 *Indicator Populates:* {out.get('indicator_populate_count')}\n"
                f"📡 *Signal Fires:* {out.get('imbalance_fire_count')}\n"
                f"📊 *Bar Closes:* {out.get('bar_close_count')}\n"
                f"📈 *OHLCV History:* {out.get('ohlcv_count')}\n"
                f"🎯 *Signal History:* {out.get('signal_count')}\n"
                f"⚖️ *Local m / n:* {out.get('m_count')} / {out.get('n_count')}\n"
                f"⚖️ *m / n (@h={out.get('h_bar')}):* {out.get('m_at_h')} / {out.get('n_at_h')}\n"
                f"🎯 *Signal:* {out.get('signal')}\n"
                f"📊 *ℛ_regime:* {out.get('regime')}\n"
                f"🧠 *Engine initialised:* {out.get('engine_initialized')}")
    if action == "reset":
        return ("🔄 *Topological Branch Reset*\n"
                "The Hilbert space projection has been re-anchored to the current\n"
                "topological branch with historical preservation.\n\n"
                f"• 📊 *History re-determined:* {out.get('bars', 0)} bars\n"
                f"• 🧠 *Engine initialised:* {out.get('engine_initialized')}\n"
                f"• 🔄 Tick count preserved: {out.get('tick')}\n"
                f"• 📈 𝒯_track runs preserved: {out.get('on_track_runs')}\n"
                f"• 📉 𝒯_stand runs preserved: {out.get('on_stand_runs')}\n"
                f"• 🎯 Signal history preserved: {out.get('signal_count')}\n"
                f"• ⚖️ Authoritative m/n reset to 0/0 (was {out.get('prev_m')}/{out.get('prev_n')})")
    if action == "start_feed":
        return (f"✅ *Price feed started*\n"
                f"📈 *Symbol:* {SYMBOL}\n"
                f"📊 *Historical Data:* {out.get('bars', 0)} bars loaded"
                f" ({'determined' if out.get('ok') else 'organic fallback'})\n"
                f"🛰️ *Provider:* `{out.get('provider') or '—'}`\n"
                f"🧠 *Initialization:* {'𝒜₃ Initialized' if out.get('engine_initialized') else '𝒜₄ Waiting for data'}\n"
                f"📈 *Indicator Passes:* {out.get('indicator_populate_count')}\n"
                f"🔮 *Status:* Monitoring for signals...")
    if action == "probe":
        return ("🔬 *Feed Probe*\n"
                f"*Status:* {'✅ OK' if not out.get('empty') else '❌ EMPTY'}\n"
                f"*Primary symbol:* `{out.get('primary_symbol')}`\n"
                f"*Active symbol:* `{out.get('active_symbol')}`\n"
                f"*Provider:* `{out.get('provider') or '—'}`\n"
                f"*Last 𝒱:* `{out.get('last_volume') or '0'}`\n"
                f"*Failure count:* {out.get('failure_count')}")
    if action == "info":
        return ("📊 *Ticker Information*\n"
                f"📈 *Symbol:* {out.get('symbol')}\n"
                f"📛 *Name:* {out.get('name', 'Unknown')}\n"
                f"💵 *Currency:* {out.get('currency', 'USD')}\n"
                f"💰 *Price:* {out.get('price')}\n"
                f"🛰️ *Provider:* `{out.get('provider') or '—'}`\n"
                f"📦 *Last 𝒱:* `{out.get('volume')}`")
    if action in ("webapp", "webgui", "mini"):
        return ("🌐 *ÆEA Dashboard / Mini App*\n"
                f"*Local URL:* `{out.get('local_url')}`\n"
                f"*{out.get('preview_hint')}*\n"
                "The dashboard is the Mini App: symbol picker, FVG drawing, "
                "projection, controls, and toasts live there.")
    if action == "whoami":
        return ("🪪 *Identity*\n"
                f"*chat_id:* `{out.get('chat_id') or '—'}`\n"
                f"*user_id:* `{out.get('user_id') or '—'}`\n"
                f"*Bound chat:* `{out.get('bound_chat_id') or '—'}`\n"
                f"*Gate:* {out.get('gate')} - "
                f"{'✅ this chat is the bound chat' if out.get('is_bound_chat') else '❌ this chat is NOT the bound chat - the bot will not answer here'}\n"
                "If the bot seems unresponsive, send /help from the bound chat.")
    if action in ("apply_settings", "apply-settings", "set_settings"):
        return f"⚙️ *Settings applied - SIMULATED*\n```\n{json.dumps(out, default=str, indent=2)[:1200]}\n```"
    # Generic JSON fallback, truncated for Telegram
    return "SIMULATED: " + json.dumps(out, default=str)[:1500]

_BOT_SPLIT_TAILS = {
    ("start", "feed"): "start_feed",
    ("stop", "feed"): "stop_feed",
    ("test", "push"): "test_push",
    ("rebuild", "yf"): "rebuild_yf",
    ("apply", "settings"): "apply_settings",
}

def _bot_normalize_command(cmd: str, args: list) -> tuple:
    """Join split commands: /start feed -> start_feed, /test push -> test_push.

    Telegram can deliver /start_feed as /start + _feed, or a user can type
    a space. Either way the intent is the underscored command. Hyphen and
    underscore spellings are treated as the same command.
    """
    c = (cmd or "").strip().lower().replace("-", "_")
    a = list(args or [])
    if a:
        joined = _BOT_SPLIT_TAILS.get((c, a[0].lower().replace("-", "_")))
        if joined:
            return joined, a[1:]
    return c, a

def _bot_extract_command(text: str, entities: Any = None) -> tuple:
    """Extract (cmd, args) from one inbound Telegram text.

    If a bot_command entity is present it is Telegram's authoritative
    parse, so use its span, then append any immediately following _...
    continuation up to the next space (Telegram can deliver /start_feed
    as entity /start plus continuation _feed). Otherwise use the first
    whitespace token. Then join split tails via _bot_normalize_command.
    """
    raw = (text or "").strip()
    if not raw.startswith("/"):
        return "", []
    cmd_token = ""
    rest = ""
    if entities:
        try:
            for ent in entities:
                if isinstance(ent, dict) and ent.get("type") == "bot_command":
                    off = int(ent.get("offset", 0))
                    ln = int(ent.get("length", 0))
                    if 0 <= off < len(raw) and ln > 0:
                        cmd_token = raw[off:off + ln]
                        after = raw[off + ln:]
                        # Continuation such as _feed with no space.
                        m = re.match(r"(_[A-Za-z0-9_]+)", after)
                        if m:
                            cmd_token = cmd_token + m.group(1)
                            rest = after[m.end():]
                        else:
                            rest = after
                        break
        except Exception:
            cmd_token = ""
    if not cmd_token:
        parts = raw.split(None, 1)
        cmd_token = parts[0]
        rest = parts[1] if len(parts) > 1 else ""
    cmd = cmd_token.split("@")[0].lower().lstrip("/")
    args = rest.split() if rest.strip() else []
    return _bot_normalize_command(cmd, args)

def _bot_handle_text(text: str, chat_id: Any, user_id: Any, engine: Any = None, source: str = "bot") -> Dict[str, Any]:
    """Parse one inbound Telegram text: /commands or JSON relay. Returns _execute_control result."""
    raw = (text or "").strip()
    if not raw:
        return {"error": "empty", "simulated": True}
    _bot_log(source, raw)
    # JSON relay: {"action":"symbol","symbol":"ETH-USD"} etc.
    if raw.startswith("{"):
        try:
            data = json.loads(raw)
            if isinstance(data, dict) and data.get("action"):
                action = str(data["action"])
                params = {k: v for k, v in data.items() if k != "action"}
                return _execute_control(action, params, source=source, engine=engine)
        except Exception as e:
            return {"error": f"bad_json: {e}", "simulated": True}
    if not raw.startswith("/"):
        # Plain text that is not a command: treat as help hint
        return {"ok": True, "help": "Send /help for commands. JSON relay also accepted: {\"action\":\"symbol\",\"symbol\":\"ETH-USD\"}", "simulated": True}
    cmd, args = _bot_extract_command(raw, None)
    # Table-driven dispatch: one _execute_control call site for the
    # no-arg commands, instead of one if/return per command.
    _NO_ARG = {"help", "start", "status", "pause", "resume", "projection", "orders", "settings",
               "test_push", "regime", "signal", "indicators", "fvg", "chart", "diagnostics",
               "reset", "start_feed", "stop_feed", "probe", "info", "webapp", "webgui", "mini",
               "rebuild_yf", "health", "fvg_clear"}
    if cmd in _NO_ARG:
        return _execute_control(cmd.replace("-", "_"), {}, source=source, engine=engine)
    if cmd == "whoami":
        return _execute_control("whoami", {"_chat_id": chat_id, "_user_id": user_id}, source=source, engine=engine)
    if cmd == "symbol":
        return _execute_control("symbol", {"symbol": args[0] if args else ""}, source=source, engine=engine)
    if cmd == "order":
        # /order BUY|SELL [lot] [sl] [tp]
        return _execute_control("order", {"side": (args[0] if args else "BUY").upper(),
                                          "lot": args[1] if len(args) > 1 else "0.01",
                                          "sl": args[2] if len(args) > 2 else "0",
                                          "tp": args[3] if len(args) > 3 else "0"}, source=source, engine=engine)
    if cmd == "close":
        return _execute_control("close", {"ticket": args[0] if args else ""}, source=source, engine=engine)
    if cmd == "fvg_add":
        return _execute_control("fvg_add", {"price": args[0] if args else "", "type": args[1] if len(args) > 1 else "top"}, source=source, engine=engine)
    if cmd == "apply_settings":
        return _execute_control("apply_settings", {}, source=source, engine=engine)
    return {"error": f"unknown_command: /{cmd} - send /help", "simulated": True}

def _bot_action_from_payload(payload: str) -> str:
    # Single place that derives the format-action from a payload.
    # _bot_handle_update used to re-parse this in 3 places.
    p = (payload or "").strip()
    if p.startswith("{"):
        try:
            return str(json.loads(p).get("action", "help"))
        except Exception:
            return "help"
    if p.startswith("/"):
        try:
            a, _ = _bot_extract_command(p, None)
            return a or "help"
        except Exception:
            return "help"
    return "help"

def _bot_handle_update(update: Dict[str, Any], engine: Any = None) -> None:
    """One getUpdates update: message / callback_query / web_app_data. Bound-chat gated."""
    try:
        msg = update.get("message") or update.get("edited_message") or {}
        cb = update.get("callback_query") or {}
        # Callback query: data is like "pause" or "order:BUY:0.01:0:0" or "close:all"
        if cb:
            chat_id = ((cb.get("message") or {}).get("chat") or {}).get("id")
            if not _bot_is_bound_chat(chat_id):
                _bot_log("bot_callback_ignored", f"unbound chat {chat_id}")
                return
            data = str(cb.get("data") or "").strip()
            _bot_log("bot_callback", data)
            # Callback data is "order:BUY:0.01:0:0" / "close:all" / "pause".
            # Convert to "/order BUY ..." / "/close ..." and reuse the
            # single _bot_handle_text parser instead of a second parser.
            if ":" in data:
                segs = data.split(":")
                if segs[0] == "order":
                    data = "/order " + " ".join(segs[1:])
                    action = "order"
                elif segs[0] == "close":
                    data = "/close " + (segs[1] if len(segs) > 1 else "all")
                    action = "close"
                else:
                    action = _bot_action_from_payload(data)
            else:
                action = _bot_action_from_payload("/" + data) if not data.startswith("/") else _bot_action_from_payload(data)
                if not data.startswith("/"):
                    data = "/" + data
            out = _bot_handle_text(data, chat_id, None, engine=engine, source="bot_callback")
            _send_via_bot_api(_bot_format_result(action, out))
            return
        if not msg:
            return
        chat_id = (msg.get("chat") or {}).get("id")
        if not _bot_is_bound_chat(chat_id):
            _bot_log("bot_ignored", f"unbound chat {chat_id} text={str(msg.get('text',''))[:80]}")
            return
        # WebApp data: message.web_app_data.data is JSON string from Telegram.WebApp.sendData()
        wad = msg.get("web_app_data") or {}
        if wad:
            payload = str(wad.get("data") or "")
            _bot_log("bot_webapp", payload)
            out = _bot_handle_text(payload, chat_id, (msg.get("from") or {}).get("id"), engine=engine, source="bot_webapp")
            _send_via_bot_api(_bot_format_result(_bot_action_from_payload(payload), out))
            return
        text = msg.get("text") or msg.get("caption") or ""
        if not text:
            return
        out = _bot_handle_text(str(text), chat_id, (msg.get("from") or {}).get("id"), engine=engine, source="bot")
        # Format-action: prefer Telegram's entity parse when present,
        # else the single payload helper.
        if text.strip().startswith("/") and (msg.get("entities") or msg.get("caption_entities")):
            try:
                cmd, _a = _bot_extract_command(text.strip(), msg.get("entities") or msg.get("caption_entities"))
            except Exception:
                cmd = _bot_action_from_payload(text)
        else:
            cmd = _bot_action_from_payload(text)
        _send_via_bot_api(_bot_format_result(cmd, out))
    except Exception:
        logger.exception("bot update handling failed")

def _bot_poll_once(engine: Any = None) -> None:
    global _BOT_OFFSET
    token = _ACTIVE_TOKEN or TELEGRAM_BOT_TOKEN_ENV or os.getenv("TELEGRAM_BOT_TOKEN", "")
    if not token:
        return
    url = f"https://api.telegram.org/bot{token}/getUpdates?timeout=5&offset={_BOT_OFFSET}&allowed_updates=%5B%22message%22%2C%22edited_message%22%2C%22callback_query%22%5D"
    try:
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=15) as r:
            body = json.loads(r.read().decode())
    except Exception as e:
        logger.warning(f"Bot getUpdates failed: {e}")
        return
    if not body.get("ok"):
        return
    for upd in body.get("result") or []:
        try:
            uid = int(upd.get("update_id", 0))
            _BOT_OFFSET = max(_BOT_OFFSET, uid + 1)
            _bot_handle_update(upd, engine=engine)
        except Exception:
            logger.exception("bot update loop failed")

def _bot_poll_loop(engine: Any = None) -> None:
    global _BOT_POLL_RUNNING
    _BOT_POLL_RUNNING = True
    logger.info("Bot relay polling started (getUpdates, bound chat only)")
    while _BOT_POLL_RUNNING:
        try:
            _bot_poll_once(engine)
        except Exception:
            logger.exception("bot poll loop error")
        time.sleep(2)

def _ensure_bot_polling(engine: Any = None) -> None:
    global _BOT_POLL_THREAD
    if _BOT_POLL_THREAD is not None and _BOT_POLL_THREAD.is_alive():
        return
    _BOT_POLL_THREAD = threading.Thread(target=_bot_poll_loop, args=(engine,), name="aei-bot-relay", daemon=True)
    _BOT_POLL_THREAD.start()

# ============================================================================
# DASHBOARD WIRING + HEADLESS LOOP (single-repo spec)
# ============================================================================
def _dashboard_links(port: int):
    """Return (preview_url_or_None, loopback_url).

    FIX (audit P0-1): Cloud Shell docs say the preview URL is
    https://$PORT-$WEB_HOST  (dash, NOT -dot-).
    Old code printed https://{port}-dot-{WEB_HOST}, which does not resolve
    to the Cloud Shell proxy, so clicking it could never load.
    Example: WEB_HOST=cs-123...cloudshell.dev, port 8080 ->
    correct https://8080-cs-123...cloudshell.dev
    """
    web_host = os.getenv("WEB_HOST", "").strip()
    loopback = f"http://127.0.0.1:{port}"
    if web_host:
        preview = f"https://{port}-{web_host}"
        return preview, loopback
    return None, loopback



def _verify_dashboard(port: int, timeout_s: float = 2.0) -> bool:
    """Poll 127.0.0.1:port/health until 200 or timeout. True if listening."""
    import urllib.request as _urllib_req
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with _urllib_req.urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as r:
                if r.status == 200:
                    return True
        except Exception:
            pass
        time.sleep(0.2)
    return False


def _maybe_start_dashboard(engine):
    """Start dashboard.py only when ENABLE_DASHBOARD=1.

    Returns (port, preview_url_or_None, loopback_url, status) where status is
    one of "on" / "off" / "failed". Callers must print OFF / FAILED visibly;
    silently returning None was why a dead dashboard looked like a working one.
    """
    if os.getenv("ENABLE_DASHBOARD", "0").strip() not in ("1", "true", "yes"):
        return None, None, None, "off"
    try:
        port = int(os.getenv("DASHBOARD_PORT", "8080").strip() or "8080")
    except ValueError:
        port = 8080
    controls = os.getenv("ENABLE_DASHBOARD_CONTROLS", "0").strip() in ("1", "true", "yes")
    token = os.getenv("DASHBOARD_TOKEN", "").strip()
    if controls and not token:
        logger.warning("ENABLE_DASHBOARD_CONTROLS=1 but DASHBOARD_TOKEN is empty; controls will stay disabled.")
        controls = False
    try:
        import dashboard as _dashboard_mod
    except Exception as e:
        logger.warning(f"Dashboard requested but dashboard.py could not be imported: {e}")
        return None, None, None, "failed"
    try:
        _dashboard_mod.start(engine, port=port, controls=controls, token=token)
    except Exception as e:
        logger.warning(f"Dashboard failed to start on port {port}: {e} (already in use? old run still holding it?)")
        return None, None, None, "failed"
    if not _verify_dashboard(port):
        logger.warning(f"Dashboard started but /health did not answer on 127.0.0.1:{port} - not printing a dead link.")
        return None, None, None, "failed"
    preview, loopback = _dashboard_links(port)
    logger.info(f"Dashboard: {preview or loopback} (127.0.0.1:{port}, controls={'on' if controls else 'off'})")
    return port, preview, loopback, "on"


def _prompt_credentials(need_token: bool = True, need_chat: bool = True):
    """Prompt only for the credentials that are actually missing.

    Token: prompted every run when missing, hidden, never written to disk.
    Chat: prompted only when missing (run.sh normally supplies it from .env).
    Returns (token_or_None, chat_or_None). EOF / non-interactive -> Nones.
    """
    token = None
    chat = None
    if need_token:
        try:
            token = getpass.getpass("Enter TELEGRAM_BOT_TOKEN (hidden, not stored): ").strip()
        except Exception:
            return None, None
    if need_chat:
        try:
            chat = input("Enter TELEGRAM_CHAT_ID: ").strip()
        except Exception:
            return None, None
    return token, chat


def main():
    global _ACTIVE_TOKEN, _ACTIVE_CHAT
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat:
        # Prompt ONLY for what is missing. run.sh normally supplies chat
        # from .env, so a normal run.sh run prompts for the token only.
        prompted_token, prompted_chat = _prompt_credentials(
            need_token=not token, need_chat=not chat
        )
        if prompted_token:
            token = prompted_token
        if prompted_chat:
            chat = prompted_chat
    if not token or not chat:
        # This logger now has a console handler, so this line is visible.
        logger.error("TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are both required (env or terminal prompt).")
        sys.exit(2)
    # Publish the credentials for this run only. Token is in memory only
    # and is never written to disk by this file. Chat and all other config
    # are persisted by run.sh in .env, not by main.py.
    _ACTIVE_TOKEN = token
    _ACTIVE_CHAT = chat

    engine = AEEA_Engine()

    # FIX (audit P1): dashboard link FIRST, before OnInit logs, and then
    # re-printed as the LAST line after every iteration, so the terminal
    # cursor (heavy vertical bar) always sits just after a fresh link.
    # Old code printed it after OnInit and only every 10 ticks (5 min at
    # UPDATE_INTERVAL=30), so it scrolled off-screen and was never ahead
    # of the cursor.
    _dash_port, _dash_preview, _dash_loopback, _dash_status = _maybe_start_dashboard(engine)
    if _dash_status == "on":
        _dash_link = _dash_preview or _dash_loopback
        print(f"Dashboard preview: {_dash_preview}" if _dash_preview else f"Dashboard: {_dash_loopback}", flush=True)
        print(f"Dashboard local: {_dash_loopback}", flush=True)
        print(f"Dashboard: in Cloud Shell click Web Preview -> Preview on port {_dash_port} (must match DASHBOARD_PORT)", flush=True)
        # UPDATED: print() above already shows these two lines - do not duplicate
        # them via logger.info, it doubled startup console output.
    elif _dash_status == "off":
        print(f"Dashboard: OFF (ENABLE_DASHBOARD=0) - set ENABLE_DASHBOARD=1 and restart to enable. Preview port must match DASHBOARD_PORT={os.getenv('DASHBOARD_PORT', '8080')}", flush=True)
        # UPDATED: print() above already shows OFF - no duplicate logger.info.
        _dash_link = None
    else:
        _dash_port_fallback = os.getenv("DASHBOARD_PORT", "8080")
        print(f"Dashboard: FAILED to start on port {_dash_port_fallback} - already in use? Old run still holding it? Engine keeps running, dashboard will NOT load.", flush=True)
        logger.warning(f"Dashboard: FAILED to start on port {_dash_port_fallback}")
        _dash_link = None

    engine.OnInit()
    _ensure_push_worker()
    _ensure_bot_polling(engine)

    # FIX (200-bar determination): seed the last 200 bars and DETERMINE
    # array + state values from them before the first feed iteration, so
    # /status, /regime, /signal, /indicators and the dashboard do not start
    # from zeroed arrays. A failed/short fetch is non-fatal: the engine
    # falls back to organic first-tick initialisation.
    _seed = {"ok": False, "bars": 0}
    try:
        _seed = engine.start_feed()
        logger.info(f"Startup history seed: ok={_seed.get('ok')} bars={_seed.get('bars')} "
                    f"engine_initialized={_seed.get('engine_initialized')} provider={_seed.get('provider')}")
    except Exception:
        logger.exception("Startup history seed failed; continuing with organic initialisation")

    _send_via_bot_api(
        f"\U0001f7e2 *AE EA started*\n*Symbol:* `{SYMBOL}`\n*Interval:* {UPDATE_INTERVAL}s\n"
        f"*History:* {_seed.get('bars', 0)} bars"
        f" ({'determined' if _seed.get('ok') else 'organic fallback'})\n"
        f"*Bound chat:* `{chat}` - send /help from THIS chat. "
        "Messages from any other chat are ignored by design.\n"
        "Commands are read via getUpdates polling. Execution is SIMULATED."
    )
    iteration = 0
    try:
        while True:
            iteration += 1
            # Dashboard pause: main loop honours dashboard.PAUSED.
            paused = _dashboard_paused()
            if paused:
                logger.info(f"itr#{iteration} paused via dashboard; feed skipped")
            else:
                try:
                    engine.update_price_from_feed()
                    st = engine.state
                    idx = st.Z - (st.y + 1)
                    regime = st.Regime[idx] if 0 <= idx < len(st.Regime) else "Unknown"
                    logger.info(
                        f"itr#{iteration} price={st.price} vol={st.last_volume} provider={st.last_provider} "
                        f"tick={st.tick} FG={st.FG} regime={regime} bars={st.bar_close_count} "
                        f"signals={len(st.signal_history)} ohlcv={len(engine.ohlcv_history)}"
                    )
                except Exception:
                    logger.exception(f"Feed iteration #{iteration} failed")
            # UPDATED (console-disconnect fix): re-print dashboard link only
            # every 10 iterations, not every iteration. Every-iteration print
            # + INFO logs flooded the terminal / preview websocket and made
            # the console look disconnected after ~1 min. Startup already
            # prints the link once; every 10th iteration is enough to keep
            # it findable. When OFF/FAILED, print nothing here.
            if _dash_status == "on" and (iteration == 1 or iteration % 10 == 0):
                _line_preview = _dash_preview or _dash_loopback
                print(f"Dashboard: {_line_preview} | Local: {_dash_loopback} | Web Preview -> Preview on port {_dash_port}", flush=True)
            time.sleep(UPDATE_INTERVAL)
    except KeyboardInterrupt:


        logger.info("Stopping (Ctrl+C).")
        _send_via_bot_api("\U0001f534 *AE EA stopped*\nExecution was SIMULATED - no broker.")

if __name__ == "__main__":
    main()