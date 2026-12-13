#!/usr/bin/env bash
# End-to-end subscription test against a running local Anshar (start it with start-anshar.sh):
# starts the webhook receiver, waits until Anshar is ready, subscribes, logs every received message,
# and terminates the subscription on Ctrl-C (or after RUN_SECONDS).
#
# Usage: scripts/oebb/run-subscription-test.sh
#
# Environment: everything subscribe.sh accepts, plus
#   PORT          webhook port [18080]
#   OUT_DIR       where received messages are saved [<repo>/target/siri-webhook/<timestamp>]
#   RUN_SECONDS   stop automatically after this many seconds [run until Ctrl-C]
#   RECEIVER_ARGS extra webhook-receiver.py args, e.g. "--pretty" or "--quiet"
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
SCRIPT_DIR="$REPO/scripts/oebb"
PORT=${PORT:-18080}
OUT_DIR=${OUT_DIR:-$REPO/target/siri-webhook/$(date +%Y%m%d-%H%M%S)}
export ANSHAR_URL=${ANSHAR_URL:-http://localhost:8012}
export ADDRESS=${ADDRESS:-http://127.0.0.1:$PORT/siri}

receiver_pid=""
subscribed=false
cleanup() {
  trap - EXIT INT TERM HUP
  if $subscribed; then
    echo
    "$SCRIPT_DIR/subscribe.sh" terminate || true
    sleep 1
  fi
  [[ -n "$receiver_pid" ]] && kill "$receiver_pid" 2>/dev/null || true
  echo
  echo "Received messages in $OUT_DIR:"
  ls "$OUT_DIR" 2>/dev/null | sed -E 's/^[0-9]+-//; s/\.xml$//' | sort | uniq -c || true
}
trap cleanup EXIT INT TERM HUP

if curl -s -o /dev/null --max-time 2 "http://127.0.0.1:$PORT/"; then
  echo "Port $PORT is already in use (an old webhook-receiver?) - stop it or set PORT" >&2
  exit 1
fi

# shellcheck disable=SC2086
python3 "$SCRIPT_DIR/webhook-receiver.py" --port "$PORT" --out "$OUT_DIR" ${RECEIVER_ARGS:-} &
receiver_pid=$!
for _ in $(seq 1 20); do
  curl -s -o /dev/null --max-time 1 "http://127.0.0.1:$PORT/" && break
  kill -0 "$receiver_pid" 2>/dev/null || { echo "webhook receiver failed to start" >&2; exit 1; }
  sleep 0.25
done

echo "Waiting for Anshar at $ANSHAR_URL ..."
for _ in $(seq 1 120); do
  curl -sf -o /dev/null "$ANSHAR_URL/ready" && break
  sleep 2
done
curl -sf -o /dev/null "$ANSHAR_URL/ready" || { echo "Anshar is not ready - start it with start-anshar.sh" >&2; exit 1; }

"$SCRIPT_DIR/subscribe.sh" subscribe
subscribed=true
echo "Subscribed - logging received messages (Ctrl-C to terminate the subscription)"

if [[ -n "${RUN_SECONDS:-}" ]]; then
  sleep "$RUN_SECONDS"
else
  wait "$receiver_pid"
fi
