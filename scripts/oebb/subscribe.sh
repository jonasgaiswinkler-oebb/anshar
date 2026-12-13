#!/usr/bin/env bash
# Create or terminate a SIRI 2.1 ET subscription on a local Anshar.
#
# Usage: scripts/oebb/subscribe.sh [subscribe|terminate]
#
# Environment (defaults in brackets):
#   ANSHAR_URL        [http://localhost:8012]
#   ADDRESS           consumer address Anshar pushes to [http://127.0.0.1:18080/siri]
#   SUBSCRIPTION_ID   [local-test-et]
#   REQUESTOR_REF     [local-test]
#   HEARTBEAT         heartbeat interval, ISO 8601 [PT30S]
#   DURATION_HOURS    subscription lifetime [2]
#   LINE_REFS         optional comma-separated LineRefs to filter on
#   DATASET_ID        optional codespace, subscribes on /anshar/subscribe/<id> (e.g. at:obb)
set -euo pipefail

command=${1:-subscribe}
ANSHAR_URL=${ANSHAR_URL:-http://localhost:8012}
ADDRESS=${ADDRESS:-http://127.0.0.1:18080/siri}
SUBSCRIPTION_ID=${SUBSCRIPTION_ID:-local-test-et}
REQUESTOR_REF=${REQUESTOR_REF:-local-test}
HEARTBEAT=${HEARTBEAT:-PT30S}
DURATION_HOURS=${DURATION_HOURS:-2}

url="$ANSHAR_URL/anshar/subscribe${DATASET_ID:+/$DATASET_ID}"
now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
message_id="$REQUESTOR_REF-$(date +%s)"

case "$command" in
  subscribe)
    end=$(date -u -d "+$DURATION_HOURS hours" +%Y-%m-%dT%H:%M:%SZ)
    lines=""
    if [[ -n "${LINE_REFS:-}" ]]; then
      lines="<Lines>"
      IFS=',' read -ra refs <<< "$LINE_REFS"
      for ref in "${refs[@]}"; do
        lines+="<LineDirection><LineRef>$ref</LineRef></LineDirection>"
      done
      lines+="</Lines>"
    fi
    body="<?xml version=\"1.0\" encoding=\"UTF-8\"?>
<Siri version=\"2.1\" xmlns=\"http://www.siri.org.uk/siri\">
  <SubscriptionRequest>
    <RequestTimestamp>$now</RequestTimestamp>
    <Address>$ADDRESS</Address>
    <RequestorRef>$REQUESTOR_REF</RequestorRef>
    <MessageIdentifier>$message_id</MessageIdentifier>
    <SubscriptionContext><HeartbeatInterval>$HEARTBEAT</HeartbeatInterval></SubscriptionContext>
    <EstimatedTimetableSubscriptionRequest>
      <SubscriberRef>$REQUESTOR_REF</SubscriberRef>
      <SubscriptionIdentifier>$SUBSCRIPTION_ID</SubscriptionIdentifier>
      <InitialTerminationTime>$end</InitialTerminationTime>
      <EstimatedTimetableRequest version=\"2.1\">
        <RequestTimestamp>$now</RequestTimestamp>
        $lines
      </EstimatedTimetableRequest>
    </EstimatedTimetableSubscriptionRequest>
  </SubscriptionRequest>
</Siri>"
    ;;
  terminate)
    body="<?xml version=\"1.0\" encoding=\"UTF-8\"?>
<Siri version=\"2.1\" xmlns=\"http://www.siri.org.uk/siri\">
  <TerminateSubscriptionRequest>
    <RequestTimestamp>$now</RequestTimestamp>
    <RequestorRef>$REQUESTOR_REF</RequestorRef>
    <MessageIdentifier>$message_id</MessageIdentifier>
    <SubscriptionRef>$SUBSCRIPTION_ID</SubscriptionRef>
  </TerminateSubscriptionRequest>
</Siri>"
    ;;
  *)
    echo "usage: $0 [subscribe|terminate]" >&2
    exit 2
    ;;
esac

echo "POST $url ($command $SUBSCRIPTION_ID -> $ADDRESS)"
response=$(curl -sS -m 30 -w '\n%{http_code}' -H 'Content-Type: application/xml' --data-binary "$body" "$url")
status=${response##*$'\n'}
xml=${response%$'\n'*}
echo "HTTP $status"
echo "$xml" | sed -E 's/></>\n</g'
if [[ "$status" != 2* ]] || ! grep -q '<Status>true</Status>' <<< "$xml"; then
  echo "subscription request failed" >&2
  exit 1
fi
