#!/usr/bin/env bash
#
# record-week.sh — capture a week of real order-book data for backtesting,
# unattended. Start it once and it records the configured pair across the
# configured venues, then stops on its own after the duration elapses.
#
# Recording reads only PUBLIC order books, so no API keys are needed.
#
#   ./scripts/record-week.sh start     # begin a detached week-long capture
#   ./scripts/record-week.sh ensure    # foreground: top up to a week, then exit
#   ./scripts/record-week.sh status    # is it running? how big is the file?
#   ./scripts/record-week.sh stop      # stop early (flushes the gzip cleanly)
#
# 'ensure' is the deploy-friendly one: it records only the *deficit* needed to
# reach RECORD_DAYS and exits immediately if the file already has enough — so
# you can run it unconditionally on every deploy.
#
# Tunable via environment (defaults in parentheses):
#   RECORD_VENUES   comma-separated ExchangeType names (BinanceSpot,Bybit)
#   RECORD_SYMBOL   pair, or comma-separated pairs      (BTC/USDT)
#   RECORD_DEPTH    L2 levels per side                  (10)
#   RECORD_DAYS     how long to record                  (7)
#   RECORD_OUT      output file                         (<recordings>/week-<pair>.jsonl.gz)
#   RECORD_APPEND   1 = resume/append on restart, 0 = truncate (1)
#   ARB_RECORDINGS_DIR  where the file lands & the dashboard looks (the bot dir)
#
# At lean defaults (2 venues, depth 10) a week is ~125 MB compressed.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
BIN="$BOT_DIR/target/release/arbitrage"
PID_FILE="$BOT_DIR/.record-week.pid"
LOG_FILE="$BOT_DIR/record-week.log"

VENUES="${RECORD_VENUES:-BinanceSpot,Bybit}"
SYMBOL="${RECORD_SYMBOL:-BTC/USDT}"
DEPTH="${RECORD_DEPTH:-10}"
DAYS="${RECORD_DAYS:-7}"
APPEND="${RECORD_APPEND:-1}"
RECORDINGS_DIR="${ARB_RECORDINGS_DIR:-$BOT_DIR}"
SECS=$(( DAYS * 24 * 3600 ))
OUT="${RECORD_OUT:-$RECORDINGS_DIR/week-${SYMBOL//\//-}.jsonl.gz}"

is_running() {
  [[ -f "$PID_FILE" ]] || return 1
  local pid
  pid="$(cat "$PID_FILE" 2>/dev/null || true)"
  [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null
}

cmd_start() {
  if is_running; then
    echo "Already recording (pid $(cat "$PID_FILE")). Use 'status' or 'stop'." >&2
    exit 1
  fi

  # Always build (incremental — fast when up to date) so the binary can't lag
  # behind the source. Set RECORD_SKIP_BUILD=1 to skip when you know it's fresh.
  if [[ "${RECORD_SKIP_BUILD:-0}" != "1" ]]; then
    echo "Building release binary…" >&2
    ( cd "$BOT_DIR" && cargo build --release )
  fi
  [[ -x "$BIN" ]] || { echo "Build did not produce $BIN" >&2; exit 1; }

  mkdir -p "$RECORDINGS_DIR"
  echo "Recording $SYMBOL on $VENUES (depth $DEPTH) for $DAYS day(s) → $OUT" >&2

  ARB_RUN_MODE=record \
  ARB_RECORD_VENUES="$VENUES" \
  ARB_RECORD_SYMBOL="$SYMBOL" \
  ARB_RECORD_DEPTH="$DEPTH" \
  ARB_RECORD_SECS="$SECS" \
  ARB_RECORD_APPEND="$([[ "$APPEND" == "1" ]] && echo true || echo false)" \
  ARB_RECORD_OUT="$OUT" \
    nohup "$BIN" >>"$LOG_FILE" 2>&1 &

  echo "$!" > "$PID_FILE"
  echo "Started (pid $!). Log: $LOG_FILE" >&2
  echo "It will stop on its own after $DAYS day(s); './scripts/record-week.sh stop' ends it early." >&2
}

cmd_ensure() {
  if [[ "${RECORD_SKIP_BUILD:-0}" != "1" ]]; then
    echo "Building release binary…" >&2
    ( cd "$BOT_DIR" && cargo build --release )
  fi
  [[ -x "$BIN" ]] || { echo "Build did not produce $BIN" >&2; exit 1; }
  mkdir -p "$RECORDINGS_DIR"
  echo "Ensuring ~$DAYS day(s) of $SYMBOL on $VENUES (depth $DEPTH) → $OUT" >&2
  # Foreground (exec): records only the deficit, then exits — suitable as a
  # deploy/cron entrypoint. No-ops instantly if the file already has enough.
  ARB_RUN_MODE=record \
  ARB_RECORD_VENUES="$VENUES" \
  ARB_RECORD_SYMBOL="$SYMBOL" \
  ARB_RECORD_DEPTH="$DEPTH" \
  ARB_RECORD_ENSURE_DAYS="$DAYS" \
  ARB_RECORD_OUT="$OUT" \
    exec "$BIN"
}

cmd_stop() {
  if ! is_running; then
    echo "Not running." >&2
    rm -f "$PID_FILE"
    return 0
  fi
  local pid
  pid="$(cat "$PID_FILE")"
  # SIGINT so the recorder flushes and finalizes the gzip trailer.
  kill -INT "$pid" 2>/dev/null || true
  for _ in $(seq 1 10); do
    is_running || break
    sleep 1
  done
  rm -f "$PID_FILE"
  echo "Stopped." >&2
}

cmd_status() {
  if is_running; then
    echo "RUNNING (pid $(cat "$PID_FILE"))"
  else
    echo "stopped"
  fi
  echo "output : $OUT"
  if [[ -f "$OUT" ]]; then
    echo "size   : $(du -h "$OUT" | cut -f1)"
    echo "updated: $(date -r "$OUT" 2>/dev/null || stat -c %y "$OUT" 2>/dev/null || echo '?')"
  else
    echo "size   : (no file yet)"
  fi
  echo "log    : $LOG_FILE"
}

case "${1:-start}" in
  start)  cmd_start ;;
  ensure) cmd_ensure ;;
  stop)   cmd_stop ;;
  status) cmd_status ;;
  *)
    echo "usage: $0 {start|ensure|stop|status}" >&2
    exit 2
    ;;
esac
