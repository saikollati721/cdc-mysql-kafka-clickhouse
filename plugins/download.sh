#!/usr/bin/env bash
# Downloads and extracts the clickhouse-kafka-connect plugin into ./plugins/.
# Idempotent — does nothing if the plugin directory already exists.

set -euo pipefail

VERSION="${CLICKHOUSE_KAFKA_CONNECT_VERSION:-v1.3.8}"
PLUGIN_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET="$PLUGIN_DIR/clickhouse-kafka-connect"

if [ -d "$TARGET" ]; then
    echo "Plugin already present at $TARGET (version $VERSION). Delete the directory to re-download."
    exit 0
fi

# As of v1.3.x the asset filename includes the 'v' prefix (e.g. clickhouse-kafka-connect-v1.3.8.zip).
# Older releases used a bare version number (e.g. clickhouse-kafka-connect-1.2.6.zip).
# Try the v-prefixed name first; fall back to the bare name for older pinned versions.
ASSET_V="clickhouse-kafka-connect-${VERSION}.zip"
ASSET_BARE="clickhouse-kafka-connect-${VERSION#v}.zip"
BASE_URL="https://github.com/ClickHouse/clickhouse-kafka-connect/releases/download/${VERSION}"

if curl -fsI "$BASE_URL/$ASSET_V" >/dev/null 2>&1; then
    ASSET="$ASSET_V"
else
    ASSET="$ASSET_BARE"
fi
URL="$BASE_URL/$ASSET"

echo "Downloading $URL ..."
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

curl -fL --retry 3 -o "$TMP/$ASSET" "$URL"

echo "Extracting to $TARGET ..."
mkdir -p "$TARGET"
unzip -q "$TMP/$ASSET" -d "$TARGET"

# Some releases nest a single subdirectory at the top — flatten it so Connect's
# plugin scanner sees jars directly under $TARGET.
inner=$(find "$TARGET" -mindepth 1 -maxdepth 1 -type d | head -n1 || true)
if [ -n "$inner" ] && [ -z "$(find "$TARGET" -maxdepth 1 -name '*.jar' -print -quit)" ]; then
    mv "$inner"/* "$TARGET/"
    rmdir "$inner"
fi

echo "Plugin installed: $(find "$TARGET" -name '*.jar' | wc -l | tr -d ' ') jars"
