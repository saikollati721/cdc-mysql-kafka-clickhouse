#!/usr/bin/env bash
# End-to-end check: write to MySQL, verify the change shows up in ClickHouse.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
[ -f "$HERE/.env" ] && set -a && . "$HERE/.env" && set +a

MYSQL="docker compose exec -T mysql mysql -u${MYSQL_APP_USER} -p${MYSQL_APP_PASSWORD} ${MYSQL_DATABASE} -N -s"
CH="docker compose exec -T clickhouse clickhouse-client --user ${CLICKHOUSE_USER} --password ${CLICKHOUSE_PASSWORD} --database ${CLICKHOUSE_DB} -q"

cd "$HERE"

wait_for_ch() {
    local query="$1"
    local expected="$2"
    local label="$3"
    local tries=30
    while (( tries-- > 0 )); do
        actual="$($CH "$query" 2>/dev/null | tr -d '[:space:]')"
        if [ "$actual" = "$expected" ]; then
            echo "  ✓ $label (got: $actual)"
            return 0
        fi
        sleep 1
    done
    echo "  ✗ $label — expected '$expected', got '$actual'" >&2
    return 1
}

echo "== test 1: insert =="
ID=$(( RANDOM + 1000 ))
$MYSQL <<SQL
INSERT INTO audience (id, account_id, name, status, size_users)
VALUES ($ID, 100, 'smoke-test-row', 'ACTIVE', 42);
SQL
wait_for_ch \
    "SELECT name FROM audience_latest WHERE id = $ID" \
    "smoke-test-row" \
    "row appeared in audience_latest"

echo "== test 2: update =="
$MYSQL <<SQL
UPDATE audience SET status = 'PAUSED', size_users = 99 WHERE id = $ID;
SQL
wait_for_ch \
    "SELECT status FROM audience_latest WHERE id = $ID" \
    "PAUSED" \
    "status updated to PAUSED"

echo "== test 3: delete =="
$MYSQL <<SQL
DELETE FROM audience WHERE id = $ID;
SQL
wait_for_ch \
    "SELECT count() FROM audience_latest WHERE id = $ID" \
    "0" \
    "row removed from audience_latest"

echo
echo "All checks passed."
