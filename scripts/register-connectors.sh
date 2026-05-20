#!/usr/bin/env bash
# Register or update both Kafka Connect connectors.
# Usage:
#   bash scripts/register-connectors.sh           # local (default)
#   bash scripts/register-connectors.sh --env prod # prod (direct REST, bypasses K8s Job)
#
# The --env flag selects which connector JSON directory to use:
#   local → connectors/local/   (plain credentials, single partition)
#   prod  → connectors/prod/    (file-based secrets, 6 partitions, IAM auth)

set -euo pipefail

ENV="local"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --env) ENV="$2"; shift 2 ;;
    *) echo "Unknown argument: $1"; exit 1 ;;
  esac
done

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONNECTOR_DIR="$HERE/connectors/$ENV"

if [ ! -d "$CONNECTOR_DIR" ]; then
  echo "Error: connector directory not found: $CONNECTOR_DIR"
  echo "Valid values for --env: local, prod"
  exit 1
fi

echo "Registering connectors from: $CONNECTOR_DIR"
echo "Connect URL: $CONNECT_URL"
echo

register() {
    local file="$1"
    local name
    name="$(jq -r .name <"$file")"

    if curl -fsS "$CONNECT_URL/connectors/$name" >/dev/null 2>&1; then
        echo "[$name] already exists — PUT-ing updated config"
        jq .config <"$file" \
          | curl -fsS -X PUT -H "Content-Type: application/json" \
                 --data @- "$CONNECT_URL/connectors/$name/config" \
          | jq -r '.name + " " + .config["connector.class"]'
    else
        echo "[$name] creating"
        curl -fsS -X POST -H "Content-Type: application/json" \
             --data @"$file" "$CONNECT_URL/connectors" \
          | jq -r '.name + " " + .config["connector.class"]'
    fi
}

register "$CONNECTOR_DIR/debezium-mysql.json"
register "$CONNECTOR_DIR/clickhouse-sink.json"

# The sink may have started before Debezium created the topics (race condition on
# first boot). Wait briefly for the source to publish its first messages, then
# restart the sink tasks so they re-join the consumer group with real partitions.
echo
echo "Waiting 15s for Debezium to create topics before restarting sink tasks..."
sleep 15
SINK_NAME=$(jq -r .name < "$CONNECTOR_DIR/clickhouse-sink.json")
TASK_COUNT=$(curl -fsS "$CONNECT_URL/connectors/$SINK_NAME/tasks" | jq 'length')
for i in $(seq 0 $(( TASK_COUNT - 1 ))); do
  curl -fsS -X POST "$CONNECT_URL/connectors/$SINK_NAME/tasks/$i/restart" >/dev/null
done
echo "Sink tasks restarted ($TASK_COUNT tasks)."

echo
echo "Status:"
for n in mysql-source-marketing clickhouse-sink-marketing; do
    state=$(curl -fsS "$CONNECT_URL/connectors/$n/status" \
      | jq -r '.connector.state + " (tasks: " + ([.tasks[].state] | join(",")) + ")"')
    printf "  %-30s %s\n" "$n" "$state"
done
