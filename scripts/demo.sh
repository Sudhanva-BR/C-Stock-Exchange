#!/usr/bin/env bash
# Starts the exchange, three liquidity bots and a trader terminal (macOS/Linux).
#
#   ./scripts/demo.sh            # build dir: ./build
#   BUILD_DIR=out ./scripts/demo.sh
#
# Stop everything with Ctrl+C in the terminal window and `quit` in the exchange.
set -euo pipefail

BUILD_DIR="${BUILD_DIR:-build}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

if [ ! -x "$BUILD_DIR/src/exchange" ]; then
  cmake -S . -B "$BUILD_DIR" -DCMAKE_BUILD_TYPE=Release
  cmake --build "$BUILD_DIR" -j
fi

mkdir -p data
"$BUILD_DIR/src/exchange" --no-spin "$@" &
EXCHANGE_PID=$!
sleep 1

for index in 1 2 3; do
  "$BUILD_DIR/tools/liquidity_bot" --user "bot$index" --seed "$index" --quiet &
done
"$BUILD_DIR/tools/web_dashboard" &
sleep 1

echo
echo "exchange pid $EXCHANGE_PID; bots running; dashboard at http://127.0.0.1:8080"
echo "Opening the trader terminal (trader1/pass)."
echo "Try: top | book AAPL | buy AAPL 100 189.40 | pos | fills | quit"
echo
"$BUILD_DIR/tools/trader_terminal" --user trader1 --pass pass || true

echo "stopping..."
kill %2 %3 %4 %5 2>/dev/null || true
kill "$EXCHANGE_PID" 2>/dev/null || true
wait 2>/dev/null || true
