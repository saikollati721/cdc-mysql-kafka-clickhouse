#!/usr/bin/env bash
# Stop containers, remove volumes, and restart from a clean state.
# Useful when the binlog position drifts past what Debezium expects after iterative dev.

set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$HERE"

read -r -p "This deletes all MySQL, Kafka, and ClickHouse data in this project. Continue? [y/N] " ans
[[ "$ans" =~ ^[Yy]$ ]] || { echo "aborted"; exit 1; }

docker compose down -v
echo "Volumes removed. Run 'make up && make wait && make register' to start fresh."
