# CDC Pipeline: MySQL → Kafka → ClickHouse (Open-Source)

## 1. Goal

Stream row-level changes from MySQL into ClickHouse in near-real-time using only open-source components. No managed services, no internal artifact mirrors. The pipeline must:

- Capture inserts, updates, and deletes from selected MySQL tables.
- Survive connector / broker / ClickHouse restarts without data loss or duplication beyond at-least-once semantics.
- Allow point-in-time backfill (re-snapshot) of a table without rebuilding the whole pipeline.
- Preserve update / delete semantics in ClickHouse so analytical queries return the latest row state.

## 2. Architecture

```
 ┌────────────┐  binlog   ┌─────────────────────┐  CDC events  ┌─────────┐
 │   MySQL    │──────────▶│  Kafka Connect      │─────────────▶│  Kafka  │
 │ (ROW mode) │           │  + Debezium MySQL   │              │ topics  │
 └────────────┘           │  source connector   │              └────┬────┘
                          └─────────────────────┘                   │
                                                                    │ consume
                                                                    ▼
                                                          ┌─────────────────────┐
                                                          │  Kafka Connect      │
                                                          │  + clickhouse-      │
                                                          │  kafka-connect sink │
                                                          └──────────┬──────────┘
                                                                     │ INSERT
                                                                     ▼
                                                              ┌────────────┐
                                                              │ ClickHouse │
                                                              │ (Replacing │
                                                              │ MergeTree) │
                                                              └────────────┘
```

The source and sink connectors can run in the **same** Kafka Connect cluster (one set of worker JVMs hosts both connector plugins). Splitting them into two Connect clusters is only needed if their scaling profiles diverge sharply or for blast-radius isolation.

## 3. Component choices

| Concern | Choice | Why |
|---|---|---|
| CDC source | **Debezium MySQL connector 2.x** | De-facto OSS standard for MySQL CDC, supports snapshot + streaming, schema history, transaction boundaries. |
| Streaming bus | **Apache Kafka 3.x** (KRaft mode, no ZooKeeper) | KRaft removes ZK ops burden; supported since 3.3, production-ready since 3.5. |
| Connect runtime | **Kafka Connect** (distributed mode) | Same runtime hosts source + sink; REST-managed; survives worker loss. |
| CH sink | **`clickhouse/clickhouse-kafka-connect`** | Official, Apache 2.0, understands Debezium envelope, supports exactly-once into ClickHouse via KeeperMap dedup. |
| Serialization | **JSON Schemaless** (start), **Avro + Schema Registry** (later) | JSON is simplest for bring-up; Avro+SR gives type safety + schema evolution once stable. |
| Target store | **ClickHouse 24.x** | Columnar OLAP, native `ReplacingMergeTree` for upsert semantics, `is_deleted` cleanup since 23.2. |
| ClickHouse coordination | **ClickHouse Keeper** | Drop-in ZK replacement; runs in-process with `clickhouse-server` or standalone. |

Components explicitly **rejected**:

- **Confluent Platform** images (`confluentinc/cp-*`) — they are open-source-ish but the Confluent Community License restricts some pieces (KSQL, Schema Registry post-2024). Use `apache/kafka` and `apicurio/apicurio-registry` to stay fully OSS.
- **MySQL CDC via triggers / polling** — high write-amp on MySQL, miss deletes, lag spikes. Binlog is the only sane source.
- **Materialized view directly on ClickHouse `Kafka` engine table** — works for inserts-only, breaks down on CDC update/delete semantics. The sink connector + `ReplacingMergeTree` is cleaner.

## 4. Prerequisites

### MySQL

The MySQL server must be configured for row-based binlog with full row images:

```ini
[mysqld]
server-id                = 12345
log_bin                  = mysql-bin
binlog_format            = ROW
binlog_row_image         = FULL
expire_logs_days         = 7
gtid_mode                = ON
enforce_gtid_consistency = ON
```

`gtid_mode=ON` is not strictly required but makes failover and re-snapshotting safer.

A dedicated replication user:

```sql
CREATE USER 'debezium'@'%' IDENTIFIED BY '<strong>';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
  ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;
```

### ClickHouse

ClickHouse 23.2+ for `ReplacingMergeTree(version, is_deleted)` cleanup. 24.x recommended. The sink writes into the `cdc` database; create it up front:

```sql
CREATE DATABASE cdc;
```

A dedicated user with INSERT + DDL on `cdc.*`:

```sql
CREATE USER cdc IDENTIFIED WITH sha256_password BY '<strong>';
GRANT SELECT, INSERT, ALTER, CREATE, DROP ON cdc.* TO cdc;
```

## 5. Topology

### Topic naming

Debezium emits one topic per table: `<connector.name>.<database>.<table>`. Example with `topic.prefix=mysqlA`:

```
mysqlA.marketing.audience
mysqlA.marketing.account
mysqlA.schema-changes.targeting   # DDL log
```

### Partitioning

Default Debezium partitioner hashes the primary key, which preserves per-row order. **Do not change the partitioner** unless you have a specific reason — out-of-order updates for the same key will corrupt downstream state. For per-table parallelism, increase partition count (8–16 is a common starting point per high-traffic table).

### Retention

CDC topics should be **compacted, not time-deleted**:

```
cleanup.policy=compact
min.compaction.lag.ms=3600000   # 1h, gives consumers time before dedupe
delete.retention.ms=86400000    # 1d, how long tombstones persist post-compaction
```

Compaction means the latest value per key is retained forever, which lets you rebuild ClickHouse from Kafka without going back to MySQL.

For audit / replay use cases, run a **second compacted-and-time-retained** topic in parallel (`cleanup.policy=compact,delete` + `retention.ms=…`).

## 6. Source connector: Debezium MySQL

Submitted to Kafka Connect REST at `POST /connectors`:

```json
{
  "name": "mysql-source-marketing",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "tasks.max": "1",

    "database.hostname": "mysql",
    "database.port": "3306",
    "database.user": "debezium",
    "database.password": "${file:/secrets/mysql.properties:debezium_password}",
    "database.server.id": "184054",
    "database.include.list": "targeting",
    "table.include.list": "marketing.audience,marketing.account",

    "topic.prefix": "mysqlA",
    "schema.history.internal.kafka.bootstrap.servers": "kafka:9092",
    "schema.history.internal.kafka.topic": "mysqlA.schema-history",

    "snapshot.mode": "initial",
    "snapshot.locking.mode": "minimal",
    "include.schema.changes": "true",

    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",

    "tombstones.on.delete": "true",

    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.add.fields": "op,ts_ms,source.ts_ms,source.pos,source.file"
  }
}
```

Key choices:

- **`ExtractNewRecordState` SMT** (a.k.a. unwrap) is enabled with `delete.handling.mode=rewrite`. Each Kafka value becomes the flat row from `after` plus `__op`, `__ts_ms`, `__source_pos`, `__source_file`, and `__deleted` ("true"/"false"). This is the format `clickhouse-kafka-connect` consumes most naturally. **Without unwrap**, you'd be writing the full Debezium envelope and would need to materialize before/after/op in ClickHouse yourself.
- **`tombstones.on.delete=true`** keeps the null-value tombstone in Kafka after the rewrite (so log compaction can drop the key). The rewrite SMT also emits a regular record with `__deleted=true`, which is what the sink uses.
- **`snapshot.locking.mode=minimal`** acquires a global lock only for the brief moment Debezium reads the binlog position, then releases. Default is `extended` (lock during snapshot) — minimal is safe for InnoDB and avoids blocking writes.
- **`tasks.max=1`** because MySQL has a single binlog stream — extra tasks would idle.

### Type handling

Debezium emits some MySQL types in unexpected shapes. Most-bitten cases:

| MySQL type | Default Debezium output | Recommended `column.propagate.source.type` and CH handling |
|---|---|---|
| `DECIMAL` | Base64 string | Add `"decimal.handling.mode": "double"` (or `"string"`) to make it ingestible. |
| `DATETIME` | int64 microseconds from epoch | Set `"time.precision.mode": "connect"` for ISO strings, or parse as `DateTime64(6)` in CH. |
| `TINYINT(1)` | int16 | Treat as Bool in CH. |
| `JSON` | string | Map to `String` in CH; parse with `JSONExtract*` at query time. |
| `ENUM` | string of label | Map to `LowCardinality(String)` in CH. |

Set these in the connector config up front — changing later means re-snapshotting the table.

## 7. Target schema design in ClickHouse

### Per-table modeling

For each MySQL table, define **one** ClickHouse table using `ReplacingMergeTree` keyed by the MySQL primary key, with a version column derived from the source binlog position and an `is_deleted` flag derived from `__deleted`:

```sql
CREATE TABLE cdc.segment
(
    id           UInt64,
    name         String,
    account_id   UInt64,
    status       LowCardinality(String),
    created_at   DateTime64(3),
    updated_at   DateTime64(3),

    _version     UInt64,         -- source.ts_ms * 1e6 + source.pos (monotonic)
    is_deleted   UInt8 DEFAULT 0
)
ENGINE = ReplacingMergeTree(_version, is_deleted)
ORDER BY id
SETTINGS
    clean_deleted_rows = 'Always',
    index_granularity = 8192;
```

Key decisions:

- **`ReplacingMergeTree(_version, is_deleted)`** — on merge, ClickHouse keeps the row with the highest `_version` per `ORDER BY` key, and if `is_deleted=1` on the kept row, drops it.
- **`_version`** must be monotonic per primary key. Use the source `ts_ms` (millisecond timestamp from MySQL) concatenated with binlog position. The sink connector can compute this via a CH `MATERIALIZED` column or you compute it in an intermediate `Null` engine table — see below.
- **`clean_deleted_rows = 'Always'`** is a ClickHouse 23.2+ table-level setting that makes `is_deleted=1` rows disappear during background merges. Without it, deletes survive forever and you must filter with `WHERE is_deleted = 0` in every query.
- **`ORDER BY id`** uses the primary key only. If your common query pattern filters on `account_id`, add it: `ORDER BY (account_id, id)`. CH ordering keys also determine deduplication — the entire `ORDER BY` tuple must match for two rows to be considered "the same row" for replacement.

### Reading the latest state

Even with `clean_deleted_rows = 'Always'`, merges are eventual. Production query patterns:

**Always-correct (slow on large tables):**
```sql
SELECT * FROM cdc.segment FINAL WHERE account_id = 42;
```

**Eventually-correct (fast):**
```sql
SELECT * FROM cdc.segment WHERE account_id = 42 AND is_deleted = 0;
```

**Compromise (correct, faster than FINAL):**
```sql
SELECT argMax(name, _version) AS name,
       argMax(status, _version) AS status,
       max(_version) AS _version,
       argMax(is_deleted, _version) AS is_deleted
FROM cdc.segment
WHERE account_id = 42
GROUP BY id
HAVING is_deleted = 0;
```

Wrap the `argMax`/`GROUP BY` form in a view (`CREATE VIEW cdc.audience_latest AS …`) so consumers don't deal with it.

### Type mapping cheat sheet

| MySQL | ClickHouse |
|---|---|
| `TINYINT(1)` | `Bool` (or `UInt8`) |
| `SMALLINT` | `Int16` |
| `INT` / `INTEGER` | `Int32` |
| `BIGINT` | `Int64` (`UInt64` if unsigned) |
| `DECIMAL(p,s)` | `Decimal(p,s)` — but only if you set `decimal.handling.mode=precise` and the sink decodes it; otherwise `Float64` |
| `FLOAT` / `DOUBLE` | `Float32` / `Float64` |
| `CHAR(n)` / `VARCHAR(n)` | `String` (or `FixedString(n)` if always full) |
| `TEXT` / `LONGTEXT` | `String` |
| `DATE` | `Date` |
| `DATETIME(n)` / `TIMESTAMP(n)` | `DateTime64(n)` |
| `JSON` | `String` (parse on read) |
| `ENUM('a','b')` | `LowCardinality(String)` |
| `BLOB` / `BINARY` | `String` (UTF-8 unsafe — treat bytes) |
| `NULL`-able column | wrap as `Nullable(T)` — but avoid for high-cardinality keys (kills CH performance) |

### Staging vs. final pattern (recommended)

Writing the sink directly into the final `ReplacingMergeTree` works, but introduces coupling between sink format and analytical schema. A cleaner pattern:

1. **`cdc.audience_raw`** — `Null` engine table whose columns match the sink output exactly (all Debezium metadata fields).
2. **Materialized view** `cdc.audience_mv` reads from `audience_raw`, computes `_version`, and inserts into `cdc.segment`.
3. **`cdc.segment`** — `ReplacingMergeTree`, the user-facing analytical table.

This isolates the sink-driven shape from the query-driven shape and lets you reshape the analytical table without touching the connector.

```sql
CREATE TABLE cdc.audience_raw
(
    id UInt64,
    name String,
    account_id UInt64,
    status String,
    created_at DateTime64(3),
    updated_at DateTime64(3),
    __op LowCardinality(String),
    __ts_ms UInt64,
    __source_pos UInt64,
    __source_file String,
    __deleted String          -- "true" or "false" from rewrite SMT
)
ENGINE = Null;

CREATE MATERIALIZED VIEW cdc.audience_mv TO cdc.segment AS
SELECT
    id, name, account_id, status, created_at, updated_at,
    __ts_ms * 1000000 + __source_pos AS _version,
    if(__deleted = 'true', 1, 0) AS is_deleted
FROM cdc.audience_raw;
```

The sink writes to `cdc.audience_raw`; users read `cdc.segment`.

## 8. Sink connector: clickhouse-kafka-connect

```json
{
  "name": "clickhouse-sink-marketing",
  "config": {
    "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
    "tasks.max": "4",

    "hostname": "clickhouse",
    "port": "8123",
    "database": "cdc",
    "username": "cdc",
    "password": "${file:/secrets/clickhouse.properties:cdc_password}",
    "ssl": "false",

    ""topics.regex": "mysqlA\\.marketing\\..*

    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",

    "errors.tolerance": "none",
    "errors.deadletterqueue.topic.name": "cdc.dlq.clickhouse",
    "errors.deadletterqueue.context.headers.enable": "true",

    "exactlyOnce": "true",
    "schemas.enable": "false"
  }
}
```

Key choices:

- **`topics.regex`** lets you onboard new tables without touching the sink config — every new Debezium topic under the prefix is consumed automatically.
- **`exactlyOnce=true`** uses ClickHouse `KeeperMap` to deduplicate batches by offset. Requires `<keeper_map_path_prefix>` set in ClickHouse server config. Without it, the sink is at-least-once and you must rely on `ReplacingMergeTree` to deduplicate at query time — which is fine but means tombstone records can be replayed.
- **`tasks.max`** is per partition — set ≥ partition count of the busiest table.
- The sink **auto-creates target tables** if they don't exist (matching topic name → table name). Disable this in production (`auto.create.tables=false`) and pre-create tables — auto-creation gives no control over `ORDER BY`, partitioning, or codec choice.

### Topic-to-table mapping

By default, topic `mysqlA.marketing.audience` writes to ClickHouse table `mysqlA_targeting_segment` (dots become underscores). Override with `topic2TableMap`:

```
"topic2TableMap": "mysqlA.marketing.audience=audience_raw,mysqlA.marketing.account=account_raw"
```

## 9. Local-dev `docker-compose.yml`

```yaml
services:
  mysql:
    image: mysql:8.0
    command:
      - --server-id=12345
      - --log-bin=mysql-bin
      - --binlog-format=ROW
      - --binlog-row-image=FULL
      - --gtid-mode=ON
      - --enforce-gtid-consistency=ON
    environment:
      MYSQL_ROOT_PASSWORD: rootpw
      MYSQL_DATABASE: marketing
      MYSQL_USER: app
      MYSQL_PASSWORD: apppw
    ports: ["3306:3306"]

  kafka:
    image: apache/kafka:3.7.0
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw
    ports: ["9092:9092"]

  connect:
    image: debezium/connect:2.7
    depends_on: [kafka, mysql, clickhouse]
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: connect-cluster
      CONFIG_STORAGE_TOPIC: connect-configs
      OFFSET_STORAGE_TOPIC: connect-offsets
      STATUS_STORAGE_TOPIC: connect-status
      CONFIG_STORAGE_REPLICATION_FACTOR: 1
      OFFSET_STORAGE_REPLICATION_FACTOR: 1
      STATUS_STORAGE_REPLICATION_FACTOR: 1
      KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_KEY_CONVERTER_SCHEMAS_ENABLE: "false"
      CONNECT_VALUE_CONVERTER_SCHEMAS_ENABLE: "false"
      # mount the ClickHouse sink plugin into the Debezium image's plugin path
      CONNECT_PLUGIN_PATH: "/kafka/connect,/plugins"
    volumes:
      - ./plugins/clickhouse-kafka-connect:/plugins/clickhouse-kafka-connect:ro
    ports: ["8083:8083"]

  clickhouse:
    image: clickhouse/clickhouse-server:24.3
    ulimits:
      nofile: { soft: 262144, hard: 262144 }
    environment:
      CLICKHOUSE_DB: cdc
      CLICKHOUSE_USER: cdc
      CLICKHOUSE_PASSWORD: cdcpw
    ports:
      - "8123:8123"   # HTTP
      - "9000:9000"   # native
    volumes:
      - clickhouse-data:/var/lib/clickhouse

volumes:
  clickhouse-data:
```

The `clickhouse-kafka-connect` plugin is downloaded once into `./plugins/` from the [releases page](https://github.com/ClickHouse/clickhouse-kafka-connect/releases) (it's a single fat zip). The Debezium image already bundles the MySQL source connector, so only the sink needs to be side-loaded.

### Bring-up sequence

```bash
docker compose up -d mysql kafka clickhouse
# wait for healthchecks
docker compose up -d connect
# wait ~30s for connect REST
curl -X POST -H "Content-Type: application/json" --data @debezium-mysql.json http://localhost:8083/connectors
curl -X POST -H "Content-Type: application/json" --data @clickhouse-sink.json http://localhost:8083/connectors
```

## 10. Operational concerns

### Initial snapshot

Debezium's default `snapshot.mode=initial` takes a consistent snapshot of every included table on first start, emits one `op=r` (read) event per row, then transitions to streaming. Snapshot duration scales with table size — plan for it to take hours on large tables. Other modes:

- `schema_only` — capture DDL only, start streaming from current binlog position. Use when you've backfilled ClickHouse out-of-band.
- `never` — fail if no offsets exist. Safest for accidental re-snapshots.
- `when_needed` — re-snapshot if binlog position has aged out.

### Incremental / ad-hoc re-snapshot of one table

Debezium 1.6+ supports **incremental snapshots** via signal table:

```sql
INSERT INTO debezium_signal (id, type, data)
VALUES ('adhoc-1', 'execute-snapshot',
        '{"data-collections": ["marketing.audience"], "type": "INCREMENTAL"}');
```

The connector backfills that table in chunks while streaming continues. Requires `signal.data.collection=marketing.debezium_signal` in the connector config and a small signal table created in MySQL.

### Monitoring

Both Debezium and `clickhouse-kafka-connect` expose JMX. Minimum metrics to alert on:

- **Debezium**: `debezium.mysql:type=connector-metrics,...:MilliSecondsBehindSource` — lag in ms. Pages at > 60s sustained.
- **Connect framework**: `kafka.connect:type=connector-task-metrics:status` per task — alert on anything other than `RUNNING`.
- **Sink**: rows-per-second and error rate; DLQ topic depth.
- **ClickHouse**: `system.merges` queue length, `system.replicas` lag, `system.parts` part count per table (alert > 300).

Export via the `jmx_prometheus_javaagent` jar attached to each Connect worker.

### Schema evolution

Debezium captures DDL into the `schema-changes` topic and updates Kafka topic schemas automatically. The sink does **not** auto-`ALTER` ClickHouse — you must:

1. ALTER the ClickHouse table to add the new column (with a default).
2. Once the sink starts producing the new field, it'll begin populating.

For drop-column / type-change, the safe path is: stop the sink for that table, alter ClickHouse, restart the sink with `auto.create.tables=false`. Type **widening** (e.g., `INT` → `BIGINT`) is safe. **Narrowing** is not — re-snapshot instead.

### Scaling

- **Source side**: only one task per MySQL instance — that's a Debezium constraint, not a config option. Scale by adding more MySQL instances + more connectors.
- **Kafka**: scale by partitions per topic. CDC topics keyed on PK can be repartitioned only with care — rebalances change which partition holds a key, and ordering guarantees are per-partition.
- **Sink**: scale `tasks.max` up to `sum(partitions across consumed topics)`. Beyond that, add Connect workers.
- **ClickHouse**: scale by adding replicas (read scaling) or shards (write + storage scaling). The sink writes to a single endpoint; put a CH-aware load balancer (chproxy, or a `Distributed` table as the target) between sink and CH for write fan-out.

## 11. Failure modes & recovery

| Failure | Effect | Recovery |
|---|---|---|
| Connect worker crash | Tasks rebalance to surviving workers; brief lag spike. | Automatic if Connect cluster has ≥2 workers. |
| MySQL binlog purged before Debezium reads it | Connector stops with `OffsetOutOfRangeException`. | Either re-snapshot (lose history) or restore binlog from backup. **Mitigation**: set MySQL `binlog_expire_logs_seconds` ≥ 7 days. |
| Kafka topic deleted | Sink stops; source can recreate but loses history. | Restore from compacted backup topic. **Mitigation**: enable `delete.topic.enable=false` in production. |
| ClickHouse down | Sink retries with backoff (controlled by `errors.retry.timeout.ms`). | Restore CH; sink resumes from last committed offset. |
| Bad record (parse failure, type mismatch) | With `errors.tolerance=none` the task fails. With `all`, record goes to DLQ. | Inspect DLQ topic; fix mapping; replay manually or with `--from-offset`. |
| Duplicate inserts on retry | Without `exactlyOnce=true`, possible. `ReplacingMergeTree` dedupes at query time. | Acceptable in most analytics workloads. Enable `exactlyOnce=true` for hard guarantees. |
| Re-ordering across partitions | Impossible if PK-keyed (Debezium default). | N/A — leave default partitioner. |

## 12. Decisions to confirm before implementation

1. **Source MySQL: single instance or sharded?** Affects connector count and topic prefixing.
2. **Schema Registry: now or later?** Recommend later — JSON for bring-up, Avro+Apicurio once schemas stabilize.
3. **Exactly-once on sink?** Requires KeeperMap config in CH; ~10% throughput cost. Default to yes.
4. **Where ClickHouse runs**: single node (this doc), Replicated tables (HA), or sharded cluster (scale). Sharded changes the target table engine to `ReplicatedReplacingMergeTree` + a `Distributed` overlay.
5. **DLQ handling policy**: alert-only, or auto-replay after fix? No good default — depends on data sensitivity.
6. **Snapshot during business hours acceptable?** If not, plan first connector launch during a maintenance window; `snapshot.locking.mode=minimal` makes this much safer than `extended`.

---

## Appendix A — End-to-end smoke test

```bash
# 1. Insert a row in MySQL
mysql -h 127.0.0.1 -uapp -papppw targeting \
  -e "INSERT INTO audience (id, name, account_id, status) VALUES (1, 'test', 100, 'ACTIVE');"

# 2. See it in Kafka
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic mysqlA.marketing.audience --from-beginning --max-messages 1

# 3. See it in ClickHouse
docker compose exec clickhouse clickhouse-client --user cdc --password cdcpw \
  --query "SELECT * FROM cdc.segment WHERE id = 1 FORMAT Vertical"

# 4. Update, observe new _version in CH
mysql -h 127.0.0.1 -uapp -papppw targeting \
  -e "UPDATE audience SET status = 'PAUSED' WHERE id = 1;"
# sleep 2; rerun the SELECT — status should now be 'PAUSED'

# 5. Delete, observe is_deleted=1 (or row gone after merge)
mysql -h 127.0.0.1 -uapp -papppw targeting \
  -e "DELETE FROM audience WHERE id = 1;"
docker compose exec clickhouse clickhouse-client --user cdc --password cdcpw \
  --query "SELECT * FROM cdc.segment FINAL WHERE id = 1"  # should return nothing
```

## Appendix B — Why not the ClickHouse `Kafka` engine table?

ClickHouse has a built-in `Kafka` table engine that consumes topics directly:

```sql
CREATE TABLE cdc.audience_kafka (...) ENGINE = Kafka(...);
CREATE MATERIALIZED VIEW cdc.audience_mv TO cdc.segment AS SELECT ... FROM cdc.audience_kafka;
```

It works but has real downsides for CDC:

- **Single-threaded per table** — the `Kafka` engine consumes with one thread per table; no horizontal scaling without sharding manually.
- **No DLQ** — bad messages stall the consumer and require manual offset advancement.
- **No exactly-once** — at-least-once only.
- **Operational opacity** — failures show up only in `system.kafka_consumers` and the server log, not in any standard Connect tooling.
- **Couples CH availability to ingest** — if CH is down, ingestion stops; Kafka Connect would buffer offsets and resume.

Use it only for low-throughput, inserts-only topics where the operational simplicity outweighs the limitations. For real CDC, the Connect sink is the right choice.
