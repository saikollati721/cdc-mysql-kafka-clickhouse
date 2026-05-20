-- ClickHouse target tables for CDC ingestion.
--
-- Pattern per MySQL table:
--   <name>_raw    : Null engine — Kafka sink writes here, nothing stored on disk.
--   <name>_mv     : Materialized view — transforms Debezium envelope, inserts into <name>.
--   <name>        : ReplacingMergeTree — all CDC versions stored here.
--   <name>_latest : View — deduplicated current state (deleted rows excluded).

----------------------------------------------------------------------
-- account
----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS account_raw
(
    id           UInt64,
    name         String,
    tier         LowCardinality(String),
    created_at   DateTime64(3),
    updated_at   DateTime64(3),
    __op         LowCardinality(String),
    __ts_ms      UInt64,
    __source_pos UInt64,
    __source_file String,
    __deleted    LowCardinality(String)
)
ENGINE = Null;

CREATE TABLE IF NOT EXISTS account
(
    id          UInt64,
    name        String,
    tier        LowCardinality(String),
    created_at  DateTime64(3),
    updated_at  DateTime64(3),
    _version    UInt64,
    is_deleted  UInt8 DEFAULT 0
)
ENGINE = ReplacingMergeTree(_version, is_deleted)
ORDER BY id
SETTINGS clean_deleted_rows = 'Always', index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS account_mv TO account AS
SELECT
    id, name, tier, created_at, updated_at,
    __ts_ms * 1000000 + __source_pos AS _version,
    if(__deleted = 'true', 1, 0) AS is_deleted
FROM account_raw;

CREATE OR REPLACE VIEW account_latest AS
SELECT id, name, tier, created_at, updated_at, _version, is_deleted
FROM (
    SELECT id,
           argMax(name, _ver)       AS name,
           argMax(tier, _ver)       AS tier,
           argMax(created_at, _ver) AS created_at,
           argMax(updated_at, _ver) AS updated_at,
           max(_ver)                AS _version,
           argMax(is_deleted, _ver) AS is_deleted
    FROM (SELECT id, name, tier, created_at, updated_at, _version AS _ver, is_deleted FROM account)
    GROUP BY id
)
WHERE is_deleted = 0;

----------------------------------------------------------------------
-- audience
----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS audience_raw
(
    id           UInt64,
    account_id   UInt64,
    name         String,
    status       LowCardinality(String),
    size_users   Int64,
    metadata     Nullable(String),
    created_at   DateTime64(3),
    updated_at   DateTime64(3),
    __op         LowCardinality(String),
    __ts_ms      UInt64,
    __source_pos UInt64,
    __source_file String,
    __deleted    LowCardinality(String)
)
ENGINE = Null;

CREATE TABLE IF NOT EXISTS audience
(
    id          UInt64,
    account_id  UInt64,
    name        String,
    status      LowCardinality(String),
    size_users  Int64,
    metadata    Nullable(String),
    created_at  DateTime64(3),
    updated_at  DateTime64(3),
    _version    UInt64,
    is_deleted  UInt8 DEFAULT 0
)
ENGINE = ReplacingMergeTree(_version, is_deleted)
ORDER BY (account_id, id)
SETTINGS clean_deleted_rows = 'Always', index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS audience_mv TO audience AS
SELECT
    id, account_id, name, status, size_users, metadata, created_at, updated_at,
    __ts_ms * 1000000 + __source_pos AS _version,
    if(__deleted = 'true', 1, 0) AS is_deleted
FROM audience_raw;

CREATE OR REPLACE VIEW audience_latest AS
SELECT id, account_id, name, status, size_users, metadata, created_at, updated_at, _version, is_deleted
FROM (
    SELECT id,
           any(account_id)          AS account_id,
           argMax(name, _ver)       AS name,
           argMax(status, _ver)     AS status,
           argMax(size_users, _ver) AS size_users,
           argMax(metadata, _ver)   AS metadata,
           argMax(created_at, _ver) AS created_at,
           argMax(updated_at, _ver) AS updated_at,
           max(_ver)                AS _version,
           argMax(is_deleted, _ver) AS is_deleted
    FROM (SELECT id, account_id, name, status, size_users, metadata, created_at, updated_at, _version AS _ver, is_deleted FROM audience)
    GROUP BY id
)
WHERE is_deleted = 0;
