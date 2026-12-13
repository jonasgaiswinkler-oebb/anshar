#!/usr/bin/env bash
# Start Anshar locally with the OEBB Zugfahrt Kafka consumer (always from the latest offset, no replay).
#
# Usage: scripts/oebb/start-anshar.sh [--build] [--debug] [extra Spring Boot args...]
#   --build   rebuild target/anshar-*.jar first (also done automatically if it is missing)
#   --debug   open a JDWP debug port on localhost (DEBUG_PORT, default 5005) for attaching an IDE
#
# Environment:
#   ENV_FILE                settings file (default: scripts/oebb/.env, see scripts/oebb/.env.example)
#   KAFKA_SSL_CA_LOCATION   optional PEM CA file of the broker (default: bundled src/main/resources/oebb/eventhub-ca-tst.crt)
#   JAVA_HOME / MVN         Java 25 and Maven, if not on PATH
#   ET_BATCH_WINDOW         outbound ET batch window per subscriber (default 0s = one POST per update)
#   OEBB_LOG_LEVEL          log level of no.rutebanken.anshar.oebb (default INFO, DEBUG for more)
#   LOG_FILE                also write the console log to this file (default: target/anshar-local.log)
#   ANSHAR_LOGIN_USERNAME / ANSHAR_LOGIN_PASSWORD
#                           basic-auth login of the admin pages (/anshar/stats etc.), e.g. in .env;
#                           without them every admin page answers 401
set -euo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
SCRIPT_DIR="$REPO/scripts/oebb"
ENV_FILE=${ENV_FILE:-$SCRIPT_DIR/.env}
JAR="$REPO/target/anshar-0.0.1-SNAPSHOT.jar"
LOG_FILE=${LOG_FILE:-$REPO/target/anshar-local.log}

die() { echo "error: $*" >&2; exit 1; }

build=false
debug=false
args=()
for arg in "$@"; do
  case "$arg" in
    --build) build=true ;;
    --debug) debug=true ;;
    *) args+=("$arg") ;;
  esac
done

find_java() {
  local candidates=()
  [[ -n "${JAVA_HOME:-}" ]] && candidates+=("$JAVA_HOME/bin/java")
  command -v java >/dev/null && candidates+=("$(command -v java)")
  # The VS Code Java extension ships a JDK - handy on machines without a system Java 25
  candidates+=($(ls -d "$HOME"/.vscode-server/extensions/redhat.java-*/jre/*/bin/java 2>/dev/null | sort -r))
  for candidate in "${candidates[@]}"; do
    local version
    version=$("$candidate" -version 2>&1 | sed -nE '1s/.*version "([0-9]+).*/\1/p')
    if [[ -n "$version" && "$version" -ge 25 ]]; then
      echo "$candidate"
      return
    fi
  done
  die "Java 25+ not found - set JAVA_HOME"
}

JAVA=$(find_java)
export JAVA_HOME=$(cd "$(dirname "$JAVA")/.." && pwd)

if $build || [[ ! -f "$JAR" ]]; then
  MVN=${MVN:-$(command -v mvn || true)}
  [[ -n "$MVN" ]] || die "Maven not found - set MVN to the mvn binary"
  echo "Building Anshar ..."
  (cd "$REPO" && "$MVN" -q -DskipTests package)
fi

[[ -r "$ENV_FILE" ]] || die "$ENV_FILE not found - copy $SCRIPT_DIR/.env.example to it and fill it in"
set -a
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

if [[ -n "${KAFKA_SSL_CA_LOCATION:-}" && ! -r "$KAFKA_SSL_CA_LOCATION" ]]; then
  die "broker CA $KAFKA_SSL_CA_LOCATION not readable"
fi
for var in KAFKA_BOOTSTRAP_SERVERS_TST KAFKA_MMT_USERNAME KAFKA_MMT_PASSWORD KAFKA_TOPIC_ESTIMATEDVEHICLEJOURNEYS KAFKA_SCHEMA_REG_TST; do
  [[ -n "${!var:-}" ]] || die "$var is not set in $ENV_FILE"
done
export GOOGLE_APPLICATION_CREDENTIALS=${GOOGLE_APPLICATION_CREDENTIALS:-$REPO/src/main/resources/dummy_credentials.json}

jvm_args=(-Xmx3g "-Dlogging.config=$SCRIPT_DIR/logback-local.xml")
if $debug; then
  # Localhost only: JDWP allows arbitrary code execution. Use an SSH tunnel for remote IDEs.
  debug_address="${DEBUG_BIND:-127.0.0.1}:${DEBUG_PORT:-5005}"
  jvm_args+=("-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=$debug_address")
  echo "JDWP debug port: $debug_address"
fi

mkdir -p "$(dirname "$LOG_FILE")"
echo "Anshar on http://localhost:8012 (subscribe: POST /anshar/subscribe, stats: /anshar/stats), log: $LOG_FILE"
if [[ -z "${ANSHAR_LOGIN_USERNAME:-}" || -z "${ANSHAR_LOGIN_PASSWORD:-}" ]]; then
  echo "note: set ANSHAR_LOGIN_USERNAME/ANSHAR_LOGIN_PASSWORD (in $ENV_FILE) to log in to /anshar/stats"
fi
cd "$REPO"
"$JAVA" "${jvm_args[@]}" -jar "$JAR" \
  --anshar.subscriptions.config.path=subscriptions-oebb-zugfahrt.yml \
  --anshar.oebb.zugfahrt.kafka.enabled=true \
  --anshar.outbound.batch.window.et="${ET_BATCH_WINDOW:-0s}" \
  "${args[@]}" 2>&1 | tee "$LOG_FILE"
