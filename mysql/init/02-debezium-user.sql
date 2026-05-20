-- Replication user for Debezium.
-- Password is hard-coded for local dev. For AWS, the production password
-- lives in Secrets Manager and is set via a separate provisioning step.

CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED BY 'dbz_pwd_local';

GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT,
      LOCK TABLES
  ON *.* TO 'debezium'@'%';

-- Debezium writes a checkpoint row into its signal table when running incremental snapshots.
GRANT INSERT, UPDATE, DELETE ON marketing.debezium_signal TO 'debezium'@'%';

FLUSH PRIVILEGES;
