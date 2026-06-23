#!/usr/bin/env bash
# Chaos demo: run verified traffic, SIGKILL a random node mid-run, bring it
# back, and fail unless every request succeeded (with at most one retry).
set -euo pipefail
cd "$(dirname "$0")/.."

DURATION=${DURATION:-40s}
KILL_AFTER=${KILL_AFTER:-10}
DOWN_FOR=${DOWN_FOR:-10}

docker compose up -d --build node1 node2 node3 node4 node5 dash
sleep 3 # let gossip converge

log=$(mktemp)
docker compose run --rm load -duration "$DURATION" >"$log" 2>&1 &
load=$!
tail -f "$log" &
tailer=$!
trap 'kill $tailer 2>/dev/null || true' EXIT

# Start the clock when measured traffic begins, not during the preload.
until grep -q "^t=" "$log"; do
  if ! kill -0 $load 2>/dev/null; then break; fi # load exited early
  sleep 0.5
done
sleep "$KILL_AFTER"
victim="node$((RANDOM % 5 + 1))"
echo ">>> chaos: SIGKILL $victim"
docker compose kill -s SIGKILL "$victim"
sleep "$DOWN_FOR"
echo ">>> chaos: restarting $victim (empty store)"
docker compose start "$victim"

status=0
wait $load || status=$?
sleep 1
kill $tailer 2>/dev/null || true # it already printed the summary
echo
if [ $status -eq 0 ]; then
  echo ">>> PASS: zero failed requests while $victim was killed and rejoined"
else
  echo ">>> FAIL: see $log"
fi
exit $status
