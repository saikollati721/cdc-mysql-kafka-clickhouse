-- Sample CDC source tables.
-- MYSQL_DATABASE from .env is already created by the entrypoint; we just add tables.

USE marketing;

CREATE TABLE IF NOT EXISTS account (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    name        VARCHAR(255) NOT NULL,
    tier        ENUM('FREE','PRO','ENTERPRISE') NOT NULL DEFAULT 'FREE',
    created_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_tier (tier)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS audience (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    account_id   BIGINT UNSIGNED NOT NULL,
    name         VARCHAR(255) NOT NULL,
    status       ENUM('ACTIVE','PAUSED','ARCHIVED') NOT NULL DEFAULT 'ACTIVE',
    size_users   BIGINT NOT NULL DEFAULT 0,
    metadata     JSON NULL,
    created_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_account_id (account_id),
    CONSTRAINT fk_audience_account FOREIGN KEY (account_id) REFERENCES account(id)
) ENGINE=InnoDB;

-- Debezium signal table for incremental ad-hoc snapshots.
CREATE TABLE IF NOT EXISTS debezium_signal (
    id    VARCHAR(42) PRIMARY KEY,
    type  VARCHAR(32) NOT NULL,
    data  VARCHAR(2048) NULL
) ENGINE=InnoDB;

-- Seed data
INSERT INTO account (id, name, tier) VALUES
    (100, 'Acme Corp',  'ENTERPRISE'),
    (101, 'Globex',     'PRO'),
    (102, 'Initech',    'FREE')
ON DUPLICATE KEY UPDATE name = VALUES(name);

INSERT INTO audience (id, account_id, name, status, size_users, metadata) VALUES
    (1, 100, 'High-value EU users',      'ACTIVE', 50000, JSON_OBJECT('region','eu','model','v3')),
    (2, 100, 'Lapsed US trialists',      'PAUSED',  8000, JSON_OBJECT('region','us')),
    (3, 101, 'Mobile-app weekly active', 'ACTIVE', 125000, NULL)
ON DUPLICATE KEY UPDATE name = VALUES(name);
