#!/usr/bin/env bash
# Container entrypoint: runs the whole exchange in one container.
#
#   exchange       gateway, risk, sequencer, matching, journal, market data
#                  (all ports stay on localhost inside the container)
#   liquidity_bot  $BOTS market makers so there is always something to watch
#   web_dashboard  the only public port, $PORT
#
# Environment:
#   PORT       dashboard port (hosting platforms set this)        default 8080
#   READ_ONLY  1 = the page can watch but not trade or halt        default 1
#   BOTS       number of liquidity bots                            default 3
#   BOT_RATE   actions per second per bot                          default 60
#   JOURNAL    1 = keep data/journal.bin and replay it on restart  default 1
#   EXCHANGE_ARGS  extra options for the exchange (see exchange --help)
set -u
cd /app

PORT="${PORT:-8080}"
READ_ONLY="${READ_ONLY:-1}"
BOTS="${BOTS:-3}"
BOT_RATE="${BOT_RATE:-60}"
JOURNAL="${JOURNAL:-1}"

exchange_args=(--low-power --journal data/journal.bin)
if [ "$JOURNAL" != "1" ]; then
  exchange_args=(--low-power --no-journal)
fi

# stdin is the exchange's admin console; give it nothing so it just serves.
# shellcheck disable=SC2086
./exchange "${exchange_args[@]}" ${EXCHANGE_ARGS:-} < /dev/null &
sleep 1

for index in $(seq 1 "$BOTS"); do
  ./liquidity_bot --user "bot$index" --seed "$index" --rate "$BOT_RATE" --quiet &
done

dashboard_args=(--http-bind 0.0.0.0 --http-port "$PORT" --web-root /app/web)
if [ "$READ_ONLY" = "1" ]; then
  dashboard_args+=(--read-only)
fi
./web_dashboard "${dashboard_args[@]}" &

shutdown() {
  # SIGTERM lets the exchange flush and fsync its journal before exiting.
  kill -TERM $(jobs -p) 2>/dev/null
  wait
  exit 0
}
trap shutdown TERM INT

# If any process dies, stop the container so the platform restarts it.
wait -n
echo "a process exited unexpectedly; stopping the container" >&2
kill -TERM $(jobs -p) 2>/dev/null
wait
exit 1
