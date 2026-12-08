#!/usr/bin/env bash
# Æ Fusion — Single Repo (Fixed B) — run.sh
# POST-AUDIT FIX (audit follow-up, this file):
#  --check no longer rewrites .env at all: a .env containing a
#  TELEGRAM_BOT_TOKEN line used to have that line stripped in place
#  even on --check, contradicting "--check: no .env write". --check now
#  loads .env through a filtered stream (token line excluded) instead
#  of stripping the file. Normal runs still strip the line from the
#  file, as before. --check also gains fidelity guards for the
#  post-audit fvg_clear / fvg_add fixes, so stale files fail --check.
# AUDIT FIX (File 3): PUSH_ON_CLOSE is now live in main.py (File 1:
# close formatter branch + close_order producer). run.sh already
# persisted / exported it, so no new var is needed. This file adds
# two fail-fast guards: PUSH_* value validation (§2b) and a --check
# fidelity guard (§2c) that fails if the Files 1-2 audit fixes are
# missing (stale main.py / dashboard.py).
# Fixed B changes (see B-fixed.md §8, Appendix): persist LOG_LEVEL,
# ARC_PROJECTION_HORIZON, ARC_PROJECTION_DAMPING, MIN_PERIOD_FLOOR,
# MAX_MIN_GAP in .env (with the main.py defaults); validate them before
# writing .env; --check unchanged in behaviour. Everything else is
# unchanged from the uploaded run.sh.
# AE EA - single repo runner (run.sh) - bot is the relay
#
# Bot relay: outbound pushes via sendMessage + inbound via getUpdates polling.
# No webhook, no inbound port. Dashboard + bot share one control handler:
#   main.py:_execute_control(action, params, source, engine)
# This relay is IMPLEMENTED (not aspirational): main.py polls getUpdates in a
# daemon thread, gates to the bound TELEGRAM_CHAT_ID, and replies in-chat.
# Execution is SIMULATED (no broker).
#
# Credential rule (user-specified):
#   - TELEGRAM_BOT_TOKEN: NEVER saved. Prompted every session restart,
#     exported in memory for that run only, never written to .env / disk.
#   - Persisted in .env (B-fixed \u00a78 - this is the exact persisted set; a
#     knob not in this list is not persisted and is not documented as
#     persisted): TELEGRAM_CHAT_ID, SYMBOL, UPDATE_INTERVAL, ENABLE_DASHBOARD,
#     DASHBOARD_PORT, ENABLE_DASHBOARD_CONTROLS, DASHBOARD_TOKEN,
#     PUSH_ON_SIGNAL, PUSH_ON_EXECUTION, PUSH_ON_FVG, PUSH_ON_CLOSE,
#     PUSH_DEDUP_WINDOW_MS, LOG_LEVEL, ARC_PROJECTION_HORIZON,
#     ARC_PROJECTION_DAMPING, MIN_PERIOD_FLOOR, MAX_MIN_GAP.
#     Persisted vars are exported and saved to .env, loaded from .env next
#     run. ARC_PROJECTION_STEP is read by main.py but is NOT in this set, so
#     run.sh does not write it to .env (it still passes through untouched if
#     the shell exported it).
#
# .env is gitignored (see .gitignore) and written with mode 600.
# If .env ever contains a TELEGRAM_BOT_TOKEN line (e.g. from an old run),
# it is stripped on load and never written back - on a normal run. On
# --check the line is excluded from the load without touching the file,
# so --check truly performs no .env write.
#
# This script runs main.py in the FOREGROUND with `exec`, so Ctrl+C stops
# the engine and all engine output goes straight to this console.
#
# Startup note (main.py history replay): on start, main.py seeds the last
# 200 bars and *determines* state from them by replaying every bar through
# the real tick path. That replay can take ~30s on first start and on
# /reset / /symbol / /start_feed. It is not a hang: no orders, toasts, or
# pushes are emitted during replay. Do not Ctrl+C during it unless you
# mean to stop the engine.
#
# Usage: bash run.sh [--help] [--check]  (see --help for full usage)
set -euo pipefail
cd "$(dirname "$0")"

# --- 0. Kill any other process already listening on the selected dashboard port ---
# Paste this FIRST THING, right after `set -euo pipefail` + `cd "$(dirname "$0")"` in run.sh.
# It kills ONLY the process(es) LISTENING on that port — not every python3 / main.py.
# It does NOT kill on --help / --check, and does NOT kill if ENABLE_DASHBOARD=0.
# Port resolution matches run.sh: shell-exported DASHBOARD_PORT wins over .env, else 8080.
_KILL_SKIP=0
case "${1:-}" in
  --help|-h|help|--check|--dry-run) _KILL_SKIP=1 ;;
esac
if [ "$_KILL_SKIP" = "0" ]; then
  # --- resolve ENABLE_DASHBOARD early (env > .env > 1) ---
  _KILL_ENABLED="${ENABLE_DASHBOARD:-}"
  if [ -z "${_KILL_ENABLED+x}" ] || [ -z "$_KILL_ENABLED" ]; then
    if [ -f .env ]; then
      _KILL_ENABLED="$(grep -E '^[[:space:]]*(export[[:space:]]+)?ENABLE_DASHBOARD[[:space:]]*=' .env 2>/dev/null | tail -n 1 | sed -E "s/^[[:space:]]*(export[[:space:]]+)?ENABLE_DASHBOARD[[:space:]]*=[[:space:]]*//; s/^['\"]//; s/['\"][[:space:]]*$//" || true)"
    fi
    if [ -z "$_KILL_ENABLED" ]; then _KILL_ENABLED="1"; fi
  fi
  if [ "$_KILL_ENABLED" = "1" ]; then
    # --- resolve DASHBOARD_PORT early (env > .env > 8080) ---
    if [ -n "${DASHBOARD_PORT+x}" ] && [ -n "${DASHBOARD_PORT:-}" ]; then
      _KILL_PORT="${DASHBOARD_PORT}"
    elif [ -f .env ]; then
      _KILL_PORT="$(grep -E '^[[:space:]]*(export[[:space:]]+)?DASHBOARD_PORT[[:space:]]*=' .env 2>/dev/null | tail -n 1 | sed -E "s/^[[:space:]]*(export[[:space:]]+)?DASHBOARD_PORT[[:space:]]*=[[:space:]]*//; s/^['\"]//; s/['\"][[:space:]]*$//" || true)"
      if [ -z "$_KILL_PORT" ]; then _KILL_PORT="8080"; fi
    else
      _KILL_PORT="8080"
    fi
    if [[ "$_KILL_PORT" =~ ^[0-9]+$ ]] && [ "$_KILL_PORT" -ge 1 ] && [ "$_KILL_PORT" -le 65535 ]; then
      # --- find PIDs LISTENING on that port (ss first, fuser fallback) ---
      _KILL_PIDS=""
      if command -v ss >/dev/null 2>&1; then
        _KILL_PIDS="$(ss -ltnpH "sport = :${_KILL_PORT}" 2>/dev/null | sed -n 's/.*pid=\([0-9][0-9]*\).*/\1/p' | sort -u || true)"
      fi
      if [ -z "$_KILL_PIDS" ] && command -v fuser >/dev/null 2>&1; then
        _KILL_PIDS="$(fuser "${_KILL_PORT}/tcp" 2>/dev/null | tr ' ' '\n' | grep -E '^[0-9]+$' | sort -u || true)"
      fi
      if [ -z "$_KILL_PIDS" ] && command -v lsof >/dev/null 2>&1; then
        _KILL_PIDS="$(lsof -t -iTCP:"${_KILL_PORT}" -sTCP:LISTEN 2>/dev/null | sort -u || true)"
      fi
      if [ -n "$_KILL_PIDS" ]; then
        for _KILL_PID in $_KILL_PIDS; do
          # Never kill this run.sh itself
          if [ "$_KILL_PID" = "$$" ]; then continue; fi
          echo "Killing old process ${_KILL_PID} listening on port ${_KILL_PORT}..." >&2
          kill "$_KILL_PID" 2>/dev/null || true
        done
        # Give them up to 5s to exit cleanly, then SIGKILL survivors still listening
        for _i in 1 2 3 4 5 6 7 8 9 10; do
          sleep 0.5
          _STILL=""
          if command -v ss >/dev/null 2>&1; then
            _STILL="$(ss -ltnpH "sport = :${_KILL_PORT}" 2>/dev/null | sed -n 's/.*pid=\([0-9][0-9]*\).*/\1/p' | sort -u || true)"
          fi
          if [ -z "$_STILL" ]; then break; fi
          if [ "$_i" = "10" ]; then
            for _KILL_PID in $_STILL; do
              if [ "$_KILL_PID" = "$$" ]; then continue; fi
              echo "Force-killing ${_KILL_PID} still on port ${_KILL_PORT}..." >&2
              kill -9 "$_KILL_PID" 2>/dev/null || true
            done
          fi
        done
        sleep 0.2
        if command -v ss >/dev/null 2>&1 && ss -ltnH "sport = :${_KILL_PORT}" 2>/dev/null | grep -q .; then
          echo "Warning: port ${_KILL_PORT} still in use after kill — continuing, main.py will report the bind failure." >&2
        else
          echo "Port ${_KILL_PORT} freed." >&2
        fi
      fi
      unset _KILL_PIDS _KILL_PID _STILL _i
    else
      echo "Warning: skipping port-kill, DASHBOARD_PORT is invalid: ${_KILL_PORT}" >&2
    fi
    unset _KILL_PORT
  fi
  unset _KILL_ENABLED
fi
unset _KILL_SKIP
# --- end port-kill block ---


# --- Single source of truth for var lists (was 4 copies of PUSH_* list, 3 of the rest) ---
# B-fixed (\u00a78): LOG_LEVEL, ARC_PROJECTION_HORIZON, ARC_PROJECTION_DAMPING,
# MIN_PERIOD_FLOOR, MAX_MIN_GAP are persisted in .env like the other
# non-token vars (written always, with the main.py defaults from section 2).
# PUSH_* vars are still written / exported only when set, so an unset one
# keeps whatever main.py defaults to.
_NON_TOKEN_VARS=(TELEGRAM_CHAT_ID SYMBOL UPDATE_INTERVAL ENABLE_DASHBOARD DASHBOARD_PORT ENABLE_DASHBOARD_CONTROLS DASHBOARD_TOKEN LOG_LEVEL ARC_PROJECTION_HORIZON ARC_PROJECTION_DAMPING MIN_PERIOD_FLOOR MAX_MIN_GAP)
_PUSH_VARS=(PUSH_ON_SIGNAL PUSH_ON_EXECUTION PUSH_ON_FVG PUSH_ON_CLOSE PUSH_DEDUP_WINDOW_MS)
_ALL_VARS=("${_NON_TOKEN_VARS[@]}" "${_PUSH_VARS[@]}")

# --- 0. CLI args (before any prompt or .env write) ---
_CHECK_ONLY=0
if [ $# -gt 1 ]; then
  echo "run.sh takes at most one argument: --help or --check" >&2
  exit 2
fi
case "${1:-}" in
  --help|-h|help)
    cat >&2 <<'EOF'
Usage: bash run.sh [--help] [--check]
  (no args)   Start the engine in the foreground. Prompts for
              TELEGRAM_BOT_TOKEN every restart (never saved).
              TELEGRAM_CHAT_ID and every other var are saved to .env.
  --help      Show this usage. No prompts, no .env write.
  --check     Compile main.py + dashboard.py, validate config,
              report, exit 0. No prompts, no .env write, no engine.
Env overrides (shell-exported vars win over .env, and are saved back):
  TELEGRAM_CHAT_ID SYMBOL UPDATE_INTERVAL ENABLE_DASHBOARD
  DASHBOARD_PORT ENABLE_DASHBOARD_CONTROLS DASHBOARD_TOKEN
  PUSH_ON_SIGNAL PUSH_ON_EXECUTION PUSH_ON_FVG PUSH_ON_CLOSE
  PUSH_DEDUP_WINDOW_MS LOG_LEVEL ARC_PROJECTION_HORIZON
  ARC_PROJECTION_DAMPING MIN_PERIOD_FLOOR MAX_MIN_GAP
EOF
    exit 0
    ;;
  --check|--dry-run) _CHECK_ONLY=1 ;;
  "") : ;;
  *) echo "Unknown argument: $1 (use --help or --check)" >&2; exit 2 ;;
esac

# --- Helpers (one copy each; previously each prompt / preflight was inlined 2-3x) ---
# Strip any token line from a file (never let the token persist).
# Matches with optional leading whitespace / spaces around '='.
_strip_token_line() {
  # $1 = file. Removes lines starting with TELEGRAM_BOT_TOKEN= (with optional export).
  local f="$1"
  if [ -f "$f" ]; then
    grep -v -E '^[[:space:]]*(export[[:space:]]+)?TELEGRAM_BOT_TOKEN[[:space:]]*=' "$f" > "$f.tmp" || true
    mv "$f.tmp" "$f"
  fi
}

# Single prompt helper for all three prompts (chat / dashboard token / bot token).
# Was 3x: printf + read + empty-check + strip + empty-check again.
# $1 = var name, $2 = prompt text, $3 = 1 for hidden (read -s), 0 for visible.
# FIX vs original: DASHBOARD_TOKEN empty was accepted despite its own
# "is required" message. Now all three enforce non-empty, same message.
_prompt_required() {
  local _var="$1" _prompt="$2" _hidden="${3:-0}" _val=""
  printf '%s' "$_prompt" >&2
  if [ "$_hidden" = "1" ]; then
    if ! IFS= read -r -s _val; then echo "$_var is required." >&2; exit 2; fi
    echo "" >&2
  else
    if ! IFS= read -r _val; then echo "$_var is required." >&2; exit 2; fi
  fi
# Trim leading/trailing whitespace only; internal spaces are kept
  # (a DASHBOARD_TOKEN passphrase may contain them).
  _val="${_val#"${_val%%[![:space:]]*}"}"
  _val="${_val%"${_val##*[![:space:]]}"}"
  if [ -z "$_val" ]; then echo "$_var is required." >&2; exit 2; fi
  printf -v "$_var" '%s' "$_val"
}

# Single preflight: python3 + main.py + dashboard.py existence.
# Was 2x (once in --check, once before exec). --check adds py_compile + report;
# normal run adds the port-in-use warning. Neither prompts nor writes .env.
_preflight() {
  if ! command -v python3 >/dev/null 2>&1; then echo "python3 not found on PATH." >&2; exit 2; fi
  if [ ! -f main.py ]; then echo "main.py not found in $(pwd) - run this script from the repo directory." >&2; exit 2; fi
  if [ "${ENABLE_DASHBOARD:-0}" = "1" ] && [ ! -f dashboard.py ]; then echo "ENABLE_DASHBOARD=1 but dashboard.py not found in $(pwd)." >&2; exit 2; fi
}

# Single .env writer: atomic (.env.tmp -> .env), mode 600, never includes token.
# Was inlined once but iterated the same var lists a 2nd/3rd time for export.
_write_env() {
  {
    for _v in "${_NON_TOKEN_VARS[@]}"; do
      printf '%s=%q\n' "$_v" "${!_v:-}"
    done
    for _v in "${_PUSH_VARS[@]}"; do
      if [ -n "${!_v:-}" ]; then printf '%s=%q\n' "$_v" "${!_v}"; fi
    done
  } > .env.tmp
  mv .env.tmp .env
  chmod 600 .env
}

# Single exporter for this run: non-token vars + any set PUSH_* vars.
_export_all() {
  for _v in "${_NON_TOKEN_VARS[@]}"; do export "$_v"; done
  for _v in "${_PUSH_VARS[@]}"; do if [ -n "${!_v:-}" ]; then export "$_v"; fi; done
}

# --- 1. Load .env if present (token stripped first) ---
# Shell-exported vars win over .env: if you run
#   SYMBOL=ETH-USD bash run.sh
# that value is used for this run AND saved back to .env below.
# .env only fills in vars the shell did not already export.
_shell_vars=()
for _v in "${_ALL_VARS[@]}"; do
  if [ -n "${!_v+x}" ]; then
    _shell_vars+=("$_v")
    printf -v "_SHELL_SAVED_$_v" '%s' "${!_v}"
  fi
done
if [ -f .env ]; then
  if [ "$_CHECK_ONLY" = "1" ]; then
    # POST-AUDIT FIX: --check must not write .env. Load it through a
    # filtered stream (token line excluded) instead of stripping the
    # file in place - the file is left byte-for-byte untouched.
    set -a
    # shellcheck disable=SC1091
    source <(grep -v -E '^[[:space:]]*(export[[:space:]]+)?TELEGRAM_BOT_TOKEN[[:space:]]*=' .env || true)
    set +a
  else
    _strip_token_line .env
    set -a
    # shellcheck disable=SC1091
    source .env
    set +a
  fi
fi
# Restore shell-exported values (they take precedence over .env).
# FIX: "${_shell_vars[@]:-}" expands to ONE empty string when the array is
# empty (the normal fresh-shell case: no vars exported), so the loop ran
# once with _v="" -> _tmp="_SHELL_SAVED_" -> ${!_tmp} under `set -u`
# failed with `!_tmp: unbound variable` at line 153. Guard on length
# instead, and use ${!_tmp:-} so a missing saved var can never trip -u.
if [ "${#_shell_vars[@]}" -gt 0 ]; then
  for _v in "${_shell_vars[@]}"; do
    _tmp="_SHELL_SAVED_$_v"
    printf -v "$_v" '%s' "${!_tmp:-}"
    unset "$_tmp"
  done
fi
unset _shell_vars _tmp _v

# --- 2. Defaults for every non-token var (only when still empty) ---
: "${TELEGRAM_CHAT_ID:=}"
: "${SYMBOL:=BTC-USD}"
: "${UPDATE_INTERVAL:=30}"
: "${ENABLE_DASHBOARD:=1}"
: "${DASHBOARD_PORT:=8080}"
: "${ENABLE_DASHBOARD_CONTROLS:=0}"
: "${DASHBOARD_TOKEN:=}"
# B-fixed (\u00a78): defaults for the newly persisted knobs, matching the
# main.py defaults exactly (LOG_LEVEL INFO, horizon 30, damping 0.94,
# MIN_PERIOD_FLOOR 3, MAX_MIN_GAP 2), so a first run round-trips them
# through .env instead of leaving them unset.
: "${LOG_LEVEL:=INFO}"
: "${ARC_PROJECTION_HORIZON:=30}"
: "${ARC_PROJECTION_DAMPING:=0.94}"
: "${MIN_PERIOD_FLOOR:=3}"
: "${MAX_MIN_GAP:=2}"
# PUSH_* keep whatever main.py defaults to when unset; do not force them here.

# --- 2b. Validate config (fail fast with a clear message, not a silent main.py crash) ---
if ! [[ "${UPDATE_INTERVAL}" =~ ^[0-9]+$ ]] || [ "${UPDATE_INTERVAL}" -lt 1 ]; then
  echo "UPDATE_INTERVAL must be a positive integer, got: ${UPDATE_INTERVAL}" >&2; exit 2
fi
if ! [[ "${DASHBOARD_PORT}" =~ ^[0-9]+$ ]] || [ "${DASHBOARD_PORT}" -lt 1 ] || [ "${DASHBOARD_PORT}" -gt 65535 ]; then
  echo "DASHBOARD_PORT must be 1-65535, got: ${DASHBOARD_PORT}" >&2; exit 2
fi
for _v in ENABLE_DASHBOARD ENABLE_DASHBOARD_CONTROLS; do
  if [ "${!_v}" != "0" ] && [ "${!_v}" != "1" ]; then
    echo "$_v must be 0 or 1, got: ${!_v}" >&2; exit 2
  fi
done
unset _v
# AUDIT FIX (File 3): validate PUSH_* before writing .env / exporting.
# main.py parses PUSH_ON_* leniently — only "1" / "true" / "yes" mean
# ON, anything else silently means OFF — so a typo like
# PUSH_ON_CLOSE=2 or PUSH_ON_CLOSE=on would silently disable pushes.
# Fail fast here instead. The accepted set is exactly the values
# main.py treats as meaningful (on: 1/true/yes; off: 0/false/no);
# anything else, including "True" / "TRUE" (which main.py reads as
# OFF), is rejected so the file and the engine can never disagree.
for _v in PUSH_ON_SIGNAL PUSH_ON_EXECUTION PUSH_ON_FVG PUSH_ON_CLOSE; do
  if [ -n "${!_v:-}" ]; then
    case "${!_v}" in
      0|1|true|false|yes|no) ;;
      *) echo "$_v must be 0, 1, true, false, yes, or no, got: ${!_v}" >&2; exit 2 ;;
    esac
  fi
done
unset _v
if [ -n "${PUSH_DEDUP_WINDOW_MS:-}" ]; then
  if ! [[ "${PUSH_DEDUP_WINDOW_MS}" =~ ^[0-9]+$ ]]; then
    echo "PUSH_DEDUP_WINDOW_MS must be a non-negative integer, got: ${PUSH_DEDUP_WINDOW_MS}" >&2; exit 2
  fi
fi
# B-fixed (\u00a78): validate the newly persisted knobs before writing .env.
# main.py would crash at import on a non-integer horizon / floor / gap
# (ValueError) or an unparsable / out-of-range damping (RuntimeError), so
# fail fast here with a clear message instead of a silent main.py crash.
# LOG_LEVEL uses main.py's accepted set; anything else would silently fall
# back to INFO there, so reject it here.
case "${LOG_LEVEL^^}" in
  DEBUG|INFO|WARNING|ERROR|CRITICAL) ;;
  *) echo "LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR, or CRITICAL, got: ${LOG_LEVEL}" >&2; exit 2 ;;
esac
for _v in ARC_PROJECTION_HORIZON MIN_PERIOD_FLOOR MAX_MIN_GAP; do
  if ! [[ "${!_v}" =~ ^[0-9]+$ ]]; then
    echo "$_v must be a non-negative integer, got: ${!_v}" >&2; exit 2
  fi
done
unset _v
# ARC_PROJECTION_DAMPING must parse as a Decimal in (0, 1) - the same rule
# main.py enforces at import. A bad value makes python3 exit non-zero
# (traceback suppressed); run.sh then reports it with a clear message.
# python3 is already required (see _preflight); if it is missing, skip
# this check here and let _preflight fail fast with its own message.
if command -v python3 >/dev/null 2>&1; then
  if ! ARC_DAMPING_CHECK="${ARC_PROJECTION_DAMPING}" python3 -c 'import os, sys; from decimal import Decimal; d = Decimal(os.environ["ARC_DAMPING_CHECK"].strip()); sys.exit(0 if Decimal(0) < d < Decimal(1) else 1)' 2>/dev/null; then
    echo "ARC_PROJECTION_DAMPING must parse as a Decimal in (0, 1), got: ${ARC_PROJECTION_DAMPING}" >&2; exit 2
  fi
fi

# --- 2c. --check: preflight + compile + report, then exit before any prompt or .env write ---
if [ "$_CHECK_ONLY" = "1" ]; then
  _preflight
  python3 -m py_compile main.py || exit 2
  if [ -f dashboard.py ]; then python3 -m py_compile dashboard.py || exit 2; fi
  echo "check OK: main.py + dashboard.py compile." >&2
  # AUDIT FIX (File 3): fidelity guard. --check must fail if the
  # Files 1-2 audit fixes are missing, so a stale main.py /
  # dashboard.py can never pass --check and then run silently
  # unfixed. Markers are code, not comments, so a reworded comment
  # cannot trip them. --check only; normal runs are unchanged.
  if ! grep -q 'if kind == "close":' main.py; then echo "check FAIL: main.py is missing the close formatter branch (audit Fix 3)." >&2; exit 2; fi
  if ! grep -q '_emit_toast("close"' main.py; then echo "check FAIL: main.py is missing the close toast producer (audit Fix 3)." >&2; exit 2; fi
  if ! grep -q 'if emit_toast:' main.py; then echo "check FAIL: main.py is missing the _Top/_Bott emit_toast gate (audit Fix 1)." >&2; exit 2; fi
  if [ -f dashboard.py ]; then
    if ! grep -q '"ticket": t.get("ticket"' dashboard.py; then echo "check FAIL: dashboard.py _state() is missing the ticket/closed/idx toast projection (audit File 2)." >&2; exit 2; fi
  fi
  # POST-AUDIT FIX: fidelity guards for the fvg fixes, so a stale
  # main.py / dashboard.py can never pass --check and then run with
  # fvg_clear clearing manual anchors only, or fvg_add storing "abc".
  if ! grep -q 'st.BL.clear()' main.py; then echo "check FAIL: main.py is missing the fvg_clear engine-anchor clear (post-audit fix)." >&2; exit 2; fi
  if ! grep -q 'invalid_price' main.py; then echo "check FAIL: main.py is missing the fvg_add numeric-price validation (post-audit fix)." >&2; exit 2; fi
  if ! grep -q '_clear_engine_fvg_anchors()' dashboard.py; then echo "check FAIL: dashboard.py is missing the fvg_clear engine-anchor clear (post-audit fix)." >&2; exit 2; fi
  if ! grep -q 'invalid_price' dashboard.py; then echo "check FAIL: dashboard.py is missing the fvg_add numeric-price validation (post-audit fix)." >&2; exit 2; fi
  if ! grep -q 'st.IHKk\[j\]' main.py; then echo "check FAIL: main.py is missing the IchimokuK/T series bookkeeping (post-audit fix)." >&2; exit 2; fi
  echo "check OK: audit fixes present (close branch + producer, emit_toast gate, ticket projection)." >&2
  echo "check OK: SYMBOL=${SYMBOL} UPDATE_INTERVAL=${UPDATE_INTERVAL} ENABLE_DASHBOARD=${ENABLE_DASHBOARD} DASHBOARD_PORT=${DASHBOARD_PORT} ENABLE_DASHBOARD_CONTROLS=${ENABLE_DASHBOARD_CONTROLS}" >&2
  if [ -n "${TELEGRAM_CHAT_ID:-}" ]; then echo "check OK: TELEGRAM_CHAT_ID is set (value not shown)." >&2; else echo "check note: TELEGRAM_CHAT_ID is empty - a normal run would prompt for it once and save it to .env." >&2; fi
  echo "check OK: TELEGRAM_BOT_TOKEN is never read from .env and never written to .env." >&2
  exit 0
fi

# --- 3. Prompt for TELEGRAM_CHAT_ID once, then save it ---
# Chat is persisted, so this prompt only fires on the very first run
# (or when .env / env has no chat id). Token is NOT prompted here.
if [ -z "${TELEGRAM_CHAT_ID:-}" ]; then
  _prompt_required TELEGRAM_CHAT_ID 'Enter TELEGRAM_CHAT_ID (saved to .env, asked once): ' 0
fi

# --- 4. DASHBOARD_TOKEN: only needed when controls are on ---
# It is a non-bot-token var, so per your rule it IS saved to .env.
# Prompted (hidden) only when controls are on and it is still empty.
if [ "${ENABLE_DASHBOARD_CONTROLS:-0}" = "1" ] && [ -z "${DASHBOARD_TOKEN:-}" ]; then
  _prompt_required DASHBOARD_TOKEN 'Enter DASHBOARD_TOKEN (hidden, saved to .env): ' 1
fi

# --- 5. Save every non-token var back to .env (exported + saved) ---
_write_env

# --- 6. Export every non-token var for main.py (this run) ---
_export_all

# FIX (audit): make dashboard ON/OFF visible before token prompt, so off-by-default
# is not silent. .env pins ENABLE_DASHBOARD=0 after first run; this line shows it.
if [ "${ENABLE_DASHBOARD:-0}" = "1" ]; then
  echo "Dashboard: ENABLED - after start, use Web Preview -> Preview on port ${DASHBOARD_PORT} (must match DASHBOARD_PORT)." >&2
  if [ -n "${WEB_HOST:-}" ]; then
    echo "Dashboard: preview URL will be https://${DASHBOARD_PORT}-${WEB_HOST} | local http://127.0.0.1:${DASHBOARD_PORT}" >&2
  else
    echo "Dashboard: WEB_HOST is empty (not in Cloud Shell?) - preview URL will fall back to http://127.0.0.1:${DASHBOARD_PORT}" >&2
  fi
else
  echo "Dashboard: OFF (ENABLE_DASHBOARD=0) - run with ENABLE_DASHBOARD=1 to enable, e.g. ENABLE_DASHBOARD=1 bash run.sh" >&2
fi

# --- 7. Prompt for TELEGRAM_BOT_TOKEN EVERY session restart ---
# Never read from .env (it is stripped above), never written to .env.
# If the token is already exported in THIS shell (e.g. CI / already-exported
# for this session), reuse it for this run only. A fresh shell has no token,
# so it prompts. That is the "prompt per session restart" behaviour.
# Order matters: this is AFTER _write_env, so the token can never land in .env.
if [ -z "${TELEGRAM_BOT_TOKEN:-}" ]; then
  _prompt_required TELEGRAM_BOT_TOKEN 'Enter TELEGRAM_BOT_TOKEN (hidden, NOT saved, this session only): ' 1
fi
export TELEGRAM_BOT_TOKEN

# --- 8. Preflight, then run ---
_preflight
if [ "${ENABLE_DASHBOARD:-0}" = "1" ]; then
  if ! python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.1', ${DASHBOARD_PORT})); s.close()" 2>/dev/null; then
    echo "Warning: port ${DASHBOARD_PORT} looks already in use - the dashboard may fail to bind. Stop the other process or set DASHBOARD_PORT." >&2
  fi
fi
echo "Starting AE EA: SYMBOL=${SYMBOL} UPDATE_INTERVAL=${UPDATE_INTERVAL}s dashboard=${ENABLE_DASHBOARD} port=${DASHBOARD_PORT} controls=${ENABLE_DASHBOARD_CONTROLS}" >&2
echo "Startup seeds 200 bars and determines state via history replay (can take ~30s; no orders/toasts during replay)." >&2
# main.py prints the dashboard link first when ENABLE_DASHBOARD=1.
exec python3 main.py

# Relay check: main.py starts _ensure_bot_polling(engine) after OnInit.
# If you see 'Bot relay polling started' in the log, inbound commands work.
