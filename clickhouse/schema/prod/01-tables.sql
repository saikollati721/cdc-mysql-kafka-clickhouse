-- ClickHouse production schema — ReplicatedReplacingMergeTree with tiered storage.
-- Used by the Altinity operator via the ClickHouseInstallation CRD (aws/k8s/20-clickhouse.yaml).
-- For local schema see clickhouse/init/01-tables.sql.

CREATE DATABASE IF NOT EXISTS cdc;

----------------------------------------------------------------------
-- account
----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS cdc.account_raw ON CLUSTER '{cluster}'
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

CREATE TABLE IF NOT EXISTS cdc.account ON CLUSTER '{cluster}'
(
    id          UInt64,
    name        String,
    tier        LowCardinality(String),
    created_at  DateTime64(3),
    updated_at  DateTime64(3),
    _version    UInt64,
    is_deleted  UInt8 DEFAULT 0
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/cdc/account',
    '{replica}', _version, is_deleted
)
ORDER BY id
SETTINGS clean_deleted_rows = 'Always', storage_policy = 'tiered';
-- Enable tiered TTL after deploy:
-- ALTER TABLE cdc.account MODIFY TTL updated_at + INTERVAL 30 DAY TO VOLUME 'cold';

CREATE MATERIALIZED VIEW IF NOT EXISTS cdc.account_mv ON CLUSTER '{cluster}'
TO cdc.account AS
SELECT id, name, tier, created_at, updated_at,
       __ts_ms * 1000000 + __source_pos AS _version,
       if(__deleted = 'true', 1, 0) AS is_deleted
FROM cdc.account_raw;

CREATE OR REPLACE VIEW cdc.account_latest ON CLUSTER '{cluster}' AS
SELECT id, name, tier, created_at, updated_at, _version, is_deleted
FROM (
    SELECT id,
           argMax(name, _ver)       AS name,
           argMax(tier, _ver)       AS tier,
           argMax(created_at, _ver) AS created_at,
           argMax(updated_at, _ver) AS updated_at,
           max(_ver)                AS _version,
           argMax(is_deleted, _ver) AS is_deleted
    FROM (SELECT id, name, tier, created_at, updated_at, _version AS _ver, is_deleted FROM cdc.account)
    GROUP BY id
)
WHERE is_deleted = 0;

----------------------------------------------------------------------
-- audience
----------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS cdc.audience_raw ON CLUSTER '{cluster}'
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

CREATE TABLE IF NOT EXISTS cdc.audience ON CLUSTER '{cluster}'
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
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/cdc/audience',
    '{replica}', _version, is_deleted
)
ORDER BY (account_id, id)
SETTINGS clean_deleted_rows = 'Always', storage_policy = 'tiered';
-- Enable tiered TTL after deploy:
-- ALTER TABLE cdc.audience MODIFY TTL updated_at + INTERVAL 30 DAY TO VOLUME 'cold';

CREATE MATERIALIZED VIEW IF NOT EXISTS cdc.audience_mv ON CLUSTER '{cluster}'
TO cdc.audience AS
SELECT id, account_id, name, status, size_users, metadata, created_at, updated_at,
       __ts_ms * 1000000 + __source_pos AS _version,
       if(__deleted = 'true', 1, 0) AS is_deleted
FROM cdc.audience_raw;

CREATE OR REPLACE VIEW cdc.audience_latest ON CLUSTER '{cluster}' AS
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
    FROM (SELECT id, account_id, name, status, size_users, metadata, created_at, updated_at, _version AS _ver, is_deleted FROM cdc.audience)
    GROUP BY id
)
WHERE is_deleted = 0;
