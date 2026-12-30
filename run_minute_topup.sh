#!/bin/bash
# MINUTE TOP-UP RUNNER -> Vault. Hourly 1m Coinbase SPOT sweep for 30 coins,
# then a coverage+integrity check.
#
# Wall-clock paced inside a long-lived KeepAlive loop, NOT a launchd
# StartInterval on a one-shot. StartInterval restarts its countdown when the
# job EXITS, so the true period is interval + runtime (run_feed_ticker.sh's
# postmortem measured 82s against a specified 60s). Pacing against the wall
# clock keeps the period at 3600s regardless of how long a sweep takes.
set -u
TOOLS="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG="$HOME/RegimeData/logs/minute_topup.log"
PERIOD=3600
PY=/opt/homebrew/bin/python3
[ -x "$PY" ] || PY=$(command -v python3)
mkdir -p "$HOME/RegimeData/logs"

# ---- SINGLE-RUN LOCK (mkdir is atomic on macOS; same armor as run_spot_loop.sh)
LOCK="$TOOLS/.minute_topup.lock"
if ! mkdir "$LOCK" 2>/dev/null; then
  OWNER=$(cat "$LOCK/pid" 2>/dev/null || echo "?")
  if [ "$OWNER" != "?" ] && ! kill -0 "$OWNER" 2>/dev/null; then
    echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) stale lock from dead pid $OWNER - reclaiming ===" >> "$LOG"
    rm -rf "$LOCK"; mkdir "$LOCK" 2>/dev/null || exit 0
  else
    exit 0
  fi
fi
echo $$ > "$LOCK/pid"
trap 'rm -rf "$LOCK"' EXIT INT TERM

while true; do
  START=$(date +%s)
  {
    echo "=== $(date -u +%Y-%m-%dT%H:%M:%SZ) sweep ==="
    "$PY" "$TOOLS/minute_topup_vault.py"
    # Integrity reads the whole 1 GB file (~15 min over USB), so it runs ONCE
    # A DAY at 09Z, not hourly. The hourly pass is coverage only (~0.5s) and a
    # corrupt file still surfaces there, because the read itself fails.
    if [ "$(date -u +%H)" = "09" ]; then
      "$PY" "$TOOLS/minute_coverage_check.py" --integrity
    else
      "$PY" "$TOOLS/minute_coverage_check.py"
    fi
    echo "--- coverage exit $? (0=GREEN 1=AMBER 2=RED) ---"
  } >> "$LOG" 2>&1

  # trim log to last 5000 lines
  tail -5000 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG"

  # wall-clock pace: sleep only the remainder of the period
  ELAPSED=$(( $(date +%s) - START ))
  SLEEP=$(( PERIOD - ELAPSED ))
  [ "$SLEEP" -lt 60 ] && SLEEP=60
  sleep "$SLEEP"
done
