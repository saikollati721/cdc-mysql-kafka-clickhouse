# cdc-mysql-kafka-clickhouse

CDC pipeline: **MySQL → Kafka (Debezium) → ClickHouse**, fully open-source. Runs locally via `docker compose`; deployable to AWS (EKS + MSK) via Terraform + Kustomize.

See [`TECHNICAL_DESIGN.md`](./TECHNICAL_DESIGN.md) for architecture and rationale. AWS-specific runbook lives in [`aws/README.md`](./aws/README.md).

---

## Run locally

### Prerequisites

- Docker Desktop (or Docker Engine + Compose v2)
- `make`, `curl`, `jq`, `unzip` on `$PATH`
- ~6 GB free RAM (MySQL, Kafka, Connect, ClickHouse each take a slice)
- No process listening on ports `3306`, `8083`, `8123`, `9000`, `9092`, `9094`

> **Windows users:** run everything inside WSL2 (Ubuntu). Docker Desktop integrates with WSL2 automatically. All `make` commands work unchanged from a WSL2 terminal.

### Steps

```bash
cd cdc-mysql-kafka-clickhouse

# 1. one-time: download the ClickHouse Kafka sink plugin into ./plugins/
make plugins

# 2. bring up MySQL, Kafka (KRaft), Kafka Connect (with Debezium baked in), ClickHouse
make up

# 3. wait until all four containers report healthy (~60–90s on first boot)
make wait

# 4. register the source (Debezium MySQL) and sink (ClickHouse) connectors
make register

# 5. end-to-end smoke test: insert/update/delete in MySQL, verify in ClickHouse
make smoke-test
```

Expected smoke-test output (~10s):

```
== test 1: insert ==
  ✓ row appeared in audience_latest (got: smoke-test-row)
== test 2: update ==
  ✓ status updated to PAUSED (got: PAUSED)
== test 3: delete ==
  ✓ row removed from audience_latest (got: 0)
All checks passed.
```

### Useful targets

```bash
make help                                    # list every target
make ps                                      # container status
make connect-status                          # both connectors' state
make logs SERVICE=connect                    # tail one service
make ch                                      # interactive clickhouse-client
make mysql                                   # interactive mysql client
make kafka-topics                            # list topics
make kafka-consume TOPIC=mysqla.marketing.audience
make reregister                              # delete + recreate both connectors
make down                                    # stop, keep volumes
make nuke                                    # stop + delete volumes (full reset)
```

### What's actually running

| Service | Image | Purpose | Ports |
|---|---|---|---|
| `cdc-mysql` | `mysql:8.0` | Source DB, binlog ROW mode | `3306` |
| `cdc-kafka` | `apache/kafka:3.7.0` | KRaft single-node broker | `9092` (internal), `9094` (host) |
| `cdc-connect` | `debezium/connect:2.7` + side-loaded CH sink | Kafka Connect distributed worker | `8083` REST |
| `cdc-clickhouse` | `clickhouse/clickhouse-server:24.3` | Target OLAP store | `8123` HTTP, `9000` native |

Connector configs live under `connectors/`. They're plain JSON payloads — `make register` POSTs them to Connect's REST API.

### Add new tables

1. Add the table to `table.include.list` in `connectors/local/debezium-mysql.json` (and `connectors/prod/debezium-mysql.json` for production).
2. Add `<name>_raw` (Null engine) + `<name>` (ReplacingMergeTree) + `<name>_mv` (MV) + `<name>_latest` (view) to `clickhouse/init/01-tables.sql`. For a running stack, also run the DDL via `make ch`.
3. The sink's `topics.regex` picks up the new topic automatically — no sink change needed.
4. `make reregister` to push the updated source config.

### Common local gotchas

- **`make smoke-test` step 1 fails on first run** — the Debezium initial snapshot can take longer than the 30s wait. Re-run; subsequent inserts arrive within a second.
- **`Disk space low` from MySQL on a long-running stack** — binlogs accumulate. `make nuke` clears them.
- **Plugin not found at registration time** — `make plugins` didn't run, or the asset filename in `plugins/download.sh` doesn't match the GitHub release. Override with `CLICKHOUSE_KAFKA_CONNECT_VERSION=v1.2.x` in `.env`.

---

## Deploy to AWS

The AWS layer adds: MSK (managed Kafka) with IAM SASL auth, an EKS workload (Connect + ClickHouse + Keeper), and Secrets Manager-backed credentials. See [`aws/README.md`](./aws/README.md) for full detail; this section is the **checklist of placeholders you must replace**.

### Cluster-wide prerequisites (one-time, not provisioned by this project)

| Prereq | How |
|---|---|
| EKS cluster with OIDC provider | (your existing cluster) |
| [Altinity ClickHouse Operator](https://github.com/Altinity/clickhouse-operator) | `kubectl apply -f https://raw.githubusercontent.com/Altinity/clickhouse-operator/master/deploy/operator/clickhouse-operator-install-bundle.yaml` |
| [External Secrets Operator](https://external-secrets.io) | `helm install external-secrets external-secrets/external-secrets -n external-secrets --create-namespace` |
| `ClusterSecretStore` named `aws-secrets-manager` | See [provider docs](https://external-secrets.io/latest/provider/aws-secrets-manager/) |
| Container registry (ECR, etc.) | For the Connect image |

### Deployment order

1. **Terraform** — provisions MSK, IRSA role, Secrets Manager entries.
2. **Build & push** the Connect image (Dockerfile under `aws/docker/`).
3. **Patch placeholders** in `aws/k8s/` manifests using Terraform outputs.
4. **Apply** the manifests with Kustomize.

### Placeholders — what to replace, where, and where the value comes from

#### `aws/terraform/terraform.tfvars`

Copy `terraform.tfvars.example` to `terraform.tfvars` and fill in:

| Field | Value source |
|---|---|
| `region` | Your target AWS region |
| `environment` | `dev` / `staging` / `prod` — becomes part of resource names and SM paths |
| `vpc_id` | Existing VPC where MSK + EKS live |
| `private_subnet_ids` | Three private subnets, one per AZ (MSK requirement) |
| `client_security_group_ids` | Security group(s) attached to EKS nodes — opens MSK ports `9098`/`9094` |
| `eks_cluster_name` | EKS cluster name (used to discover the OIDC provider for IRSA) |
| `mysql_endpoint` | `host:port` of your source MySQL (RDS endpoint or external) |
| `clickhouse_endpoint` | Default `clickhouse-cdc.cdc.svc.cluster.local` works; only override if you change service names |

Passwords — **do not** put in `terraform.tfvars`; pass via environment:
```bash
export TF_VAR_mysql_debezium_password='<strong>'
export TF_VAR_clickhouse_password='<strong>'
terraform apply
```

After apply, capture outputs:
```bash
terraform output -json summary
```
You'll get back: `bootstrap_servers`, `connect_role_arn`, `mysql_secret_name`, `clickhouse_secret_name`. Keep this handy — every k8s placeholder below comes from one of these.

#### `aws/k8s/30-connect-config.yaml`

| Line | Replace with |
|---|---|
| `eks.amazonaws.com/role-arn: arn:aws:iam::000000000000:role/cdc-mysql-ch-dev-connect` | `connect_role_arn` from Terraform |
| `key: cdc-mysql-ch/dev/mysql/debezium` (appears 4×) | `mysql_secret_name` (matches `<project>-<env>/mysql/debezium`) |
| `key: cdc-mysql-ch/dev/clickhouse/cdc` (appears 3×) | `clickhouse_secret_name` |

If you changed `project_name` or `environment` in tfvars, the SM secret names change accordingly — update all six `remoteRef.key` values to match.

#### `aws/k8s/40-connect-statefulset.yaml`

| Line | Replace with |
|---|---|
| `image: <YOUR_REGISTRY>/cdc-connect:2.7` | Your pushed image, e.g. `012345678901.dkr.ecr.us-east-1.amazonaws.com/cdc-connect:2.7` |
| `value: "REPLACE_WITH_MSK_BOOTSTRAP_BROKERS_SASL_IAM"` | `bootstrap_servers` from Terraform (comma-separated `b-1.…:9098,b-2.…:9098,b-3.…:9098`) |

#### `aws/k8s/20-clickhouse.yaml`

| Line | Replace with |
|---|---|
| `cdc/password_sha256_hex: "5d136fe3a3f3b9b3f70cf5e8c8ce18d3f06d927c9e9c43f9f31f9b2a6e1f3f87"` | `printf '%s' '<your-password>' \| sha256sum` |

Use the **same password** you set in `TF_VAR_clickhouse_password` — the sink reads that one from Secrets Manager and must match what ClickHouse expects.

> **Cleaner alternative** (recommended for prod): replace the embedded password with another `ExternalSecret` and let the operator's `usersSection` template read from the projected Secret. Left out of the base manifest to keep the operator CRD readable.

#### Build & push the Connect image

```bash
docker buildx build --platform linux/amd64 \
  -t <YOUR_REGISTRY>/cdc-connect:2.7 \
  -f aws/docker/Dockerfile.connect \
  --push .
```

The Dockerfile pins `CK_CONNECT_VERSION=v1.2.6` and `MSK_IAM_AUTH_VERSION=2.1.1` — bump via `--build-arg` if you need newer.

### Apply

```bash
kubectl apply -k aws/k8s/
```

Watch:
```bash
kubectl -n cdc get pods,sts,jobs -w
```

Expected sequence (~5 min on a cold start):
1. `keeper-keeper-{0,1,2}` come up.
2. `chi-cdc-cdc-0-0-0` and `-0-1-0` come up; the operator applies the schema.
3. `mysql-debezium` and `clickhouse-cdc` Secrets appear (created by ExternalSecret).
4. `connect-{0,1}` come up.
5. `register-connectors-*` Job runs once and reports `Completed`.

### Validate

```bash
# Port-forward to Connect REST
kubectl -n cdc port-forward svc/connect-rest 8083:8083 &
curl -s localhost:8083/connectors/mysql-source-marketing/status | jq

# Query ClickHouse
kubectl -n cdc exec -it chi-cdc-cdc-0-0-0 -- \
  clickhouse-client --user cdc --password "$TF_VAR_clickhouse_password" \
  --query "SELECT count() FROM cdc.segment FINAL"
```

### Editing connector configs after deploy

Both connector JSONs are in the `cdc-connectors` ConfigMap (`aws/k8s/30-connect-config.yaml`):

```bash
$EDITOR aws/k8s/30-connect-config.yaml
kubectl apply -f aws/k8s/30-connect-config.yaml
kubectl -n cdc delete job register-connectors --ignore-not-found
kubectl apply -f aws/k8s/50-register-connectors-job.yaml
```

The Job uses `PUT /connectors/<name>/config`, which upserts — safe to re-run any number of times.

---

## Placeholder cheat sheet

Single table of every value you need to set before the AWS apply succeeds:

| File | Field / line | Source |
|---|---|---|
| `aws/terraform/terraform.tfvars` | `vpc_id` | Your VPC |
| `aws/terraform/terraform.tfvars` | `private_subnet_ids[3]` | Three private subnets (one per AZ) |
| `aws/terraform/terraform.tfvars` | `client_security_group_ids[]` | EKS workers' SG |
| `aws/terraform/terraform.tfvars` | `eks_cluster_name` | Your EKS cluster |
| `aws/terraform/terraform.tfvars` | `mysql_endpoint` | RDS / external MySQL `host:port` |
| `env` | `TF_VAR_mysql_debezium_password` | Generate strong password |
| `env` | `TF_VAR_clickhouse_password` | Generate strong password |
| `aws/k8s/30-connect-config.yaml` | ServiceAccount IRSA annotation | `terraform output connect_iam_role_arn` |
| `aws/k8s/30-connect-config.yaml` | ExternalSecret `remoteRef.key` × 7 | Match Terraform SM paths |
| `aws/k8s/40-connect-statefulset.yaml` | `image:` | Your registry path |
| `aws/k8s/40-connect-statefulset.yaml` | `BOOTSTRAP_SERVERS` env value | `terraform output msk_bootstrap_brokers_sasl_iam` |
| `aws/k8s/20-clickhouse.yaml` | `cdc/password_sha256_hex` | `sha256sum` of `TF_VAR_clickhouse_password` |
| Container registry | Push `aws/docker/Dockerfile.connect` build | Build & push manually |

---

## Layout

```
.
├── README.md                         # ← you are here
├── TECHNICAL_DESIGN.md               # architecture, trade-offs, query patterns
├── PRODUCTION_DEPLOY.md              # step-by-step AWS deployment guide
├── Makefile                          # local task runner
├── docker-compose.yml                # local infra
├── .env.example                      # copy to .env for local
├── plugins/download.sh               # fetches clickhouse-kafka-connect
├── connectors/
│   ├── local/                        # connector JSONs for local docker-compose
│   │   ├── debezium-mysql.json       #   plain credentials, 1 partition
│   │   └── clickhouse-sink.json      #   tasks.max=2, no IAM
│   └── prod/                         # connector JSONs for production (EKS + MSK)
│       ├── debezium-mysql.json       #   file-based secrets, 6 partitions, IAM auth
│       └── clickhouse-sink.json      #   tasks.max=6, exactlyOnce=true
├── mysql/init/                       # MySQL schema + Debezium user (auto-applied locally)
├── clickhouse/
│   ├── init/01-tables.sql            # local schema (ReplacingMergeTree, no cluster)
│   ├── schema/prod/01-tables.sql     # prod schema (ReplicatedReplacingMergeTree + tiered storage)
│   └── config.d/                     # listen.xml, keeper_map.xml
├── scripts/
│   ├── register-connectors.sh        # register connectors (--env local|prod)
│   ├── smoke-test.sh                 # end-to-end insert/update/delete test
│   └── reset.sh                      # wipe volumes and restart
└── aws/
    ├── README.md                     # full AWS runbook
    ├── terraform/                    # MSK + IRSA + Secrets Manager + S3 + EBS snapshots
    ├── docker/Dockerfile.connect     # Connect image with CH sink + MSK IAM jar
    └── k8s/                          # Kustomize manifests
        ├── kustomization.yaml        # configMapGenerator reads connectors/prod/ and clickhouse/schema/prod/
        ├── 00-namespace.yaml
        ├── 10-clickhouse-keeper.yaml
        ├── 15-clickhouse-serviceaccount.yaml
        ├── 20-clickhouse.yaml        # ClickHouseInstallation CRD
        ├── 25-schema-init-job.yaml   # applies clickhouse/schema/prod/01-tables.sql
        ├── 30-connect-config.yaml    # ServiceAccount + ExternalSecrets
        ├── 40-connect-statefulset.yaml
        ├── 50-register-connectors-job.yaml
        └── 60-clickhouse-ui.yaml
```

---

## Connecting BI tools

All three tools connect to ClickHouse via HTTP on port `8123`. Always use a **read-only user** — never give BI tools the `cdc` admin credentials.

### Create a read-only analytics user (do this first)

**Local:**
```bash
make ch
```
```sql
CREATE USER analytics IDENTIFIED WITH plaintext_password BY 'analytics-password';
GRANT SELECT ON cdc.account_latest TO analytics;
GRANT SELECT ON cdc.audience_latest TO analytics;
-- Add more _latest views as you onboard new tables
```

**Production:**
```bash
kubectl -n cdc exec -it chi-cdc-cdc-0-0-0 -- \
  clickhouse-client --user cdc --password '<your-password>'
```
```sql
CREATE USER analytics ON CLUSTER '{cluster}'
  IDENTIFIED WITH sha256_password BY 'analytics-password';
GRANT SELECT ON cdc.account_latest TO analytics;
GRANT SELECT ON cdc.audience_latest TO analytics;
```

---

### Power BI

Uses the ClickHouse ODBC driver (Windows only).

**Local:**
1. Download and install the [ClickHouse ODBC driver](https://github.com/ClickHouse/clickhouse-odbc/releases)
2. Create a System DSN in Windows ODBC Data Sources:
   - Driver: `ClickHouse ODBC Driver`
   - Host: `127.0.0.1`, Port: `8123`, Database: `cdc`
3. In Power BI Desktop: **Get Data → ODBC → select your DSN**
4. Login: `analytics` / `analytics-password`
5. Query `cdc.audience_latest`, `cdc.account_latest`

**Production:**
- Same steps, but Host is your internal ALB DNS (e.g. `clickhouse.internal.yourcompany.com`)
- Requires VPN access to the internal ALB (see `aws/k8s/60-clickhouse-ui.yaml` Ingress section)
- Port remains `8123`

---

### Tableau

Uses the ClickHouse JDBC driver or the official Tableau connector.

**Local:**
1. Download [clickhouse-jdbc jar](https://github.com/ClickHouse/clickhouse-java/releases) (the `-all` fat jar)
2. Copy to Tableau drivers folder:
   - Mac: `~/Library/Tableau/Drivers/`
   - Windows: `C:\Program Files\Tableau\Drivers\`
3. In Tableau Desktop: **Connect → Other Databases (JDBC)**
   - URL: `jdbc:clickhouse://127.0.0.1:8123/cdc`
   - Username: `analytics`, Password: `analytics-password`
4. Select tables: `audience_latest`, `account_latest`

**Production:**
- URL: `jdbc:clickhouse://<internal-alb-host>:8123/cdc`
- Alternatively use the [official Tableau ClickHouse connector](https://www.tableau.com/solutions/clickhouse) from Tableau Exchange — no manual jar needed

---

### Grafana

Has a native ClickHouse plugin — easiest of the three.

**Local — add to `docker-compose.yml`:**
```yaml
grafana:
  image: grafana/grafana:11.0.0
  container_name: cdc-grafana
  ports:
    - "3000:3000"
  environment:
    GF_SECURITY_ADMIN_PASSWORD: admin
  depends_on:
    clickhouse:
      condition: service_healthy
  restart: unless-stopped
```

Then:
```bash
docker compose up -d grafana
```

1. Open http://localhost:3000, login `admin/admin`
2. **Plugins → Search "ClickHouse" → Install**
3. **Data Sources → Add → ClickHouse**
   - Server address: `http://clickhouse:8123` (use container name, not localhost)
   - Username: `analytics`, Password: `analytics-password`
   - Default database: `cdc`
4. Build dashboards querying `audience_latest`, `account_latest`

**Production — add to `aws/k8s/kustomization.yaml`:**

Create `aws/k8s/70-grafana.yaml`:
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: grafana
  namespace: cdc
spec:
  replicas: 1
  selector:
    matchLabels:
      app: grafana
  template:
    metadata:
      labels:
        app: grafana
    spec:
      containers:
        - name: grafana
          image: grafana/grafana:11.0.0
          ports:
            - containerPort: 3000
          env:
            - name: GF_SECURITY_ADMIN_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: grafana-admin   # create separately
                  key: password
---
apiVersion: v1
kind: Service
metadata:
  name: grafana
  namespace: cdc
spec:
  type: ClusterIP
  selector:
    app: grafana
  ports:
    - port: 3000
      targetPort: 3000
```

Point the ClickHouse data source at `http://clickhouse-cdc.cdc.svc.cluster.local:8123`.

---

## Adding new MySQL tables

The pipeline is designed to scale — adding a table is a repeatable 4-step process.

**Example: adding a `campaign` table**

### Step 1 — MySQL schema

**Local** — add to `mysql/init/01-schema.sql` (takes effect on next `make nuke && make up`), or run directly on a live stack:
```bash
make mysql
```
```sql
CREATE TABLE IF NOT EXISTS campaign (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    account_id  BIGINT UNSIGNED NOT NULL,
    name        VARCHAR(255) NOT NULL,
    status      ENUM('DRAFT','ACTIVE','ENDED') NOT NULL DEFAULT 'DRAFT',
    budget      DECIMAL(12,2) NOT NULL DEFAULT 0,
    created_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at  DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_account_id (account_id)
) ENGINE=InnoDB;
```

**Production** — run the same DDL on your RDS instance via any MySQL client.

### Step 2 — ClickHouse tables

**Local** — add to `clickhouse/init/01-tables.sql`, then run on the live stack:
```bash
make ch
```
```sql
CREATE TABLE IF NOT EXISTS campaign_raw (
    id UInt64, account_id UInt64, name String,
    status LowCardinality(String), budget Float64,
    created_at DateTime64(3), updated_at DateTime64(3),
    __op LowCardinality(String), __ts_ms UInt64,
    __source_pos UInt64, __source_file String,
    __deleted LowCardinality(String)
) ENGINE = Null;

CREATE TABLE IF NOT EXISTS campaign (
    id UInt64, account_id UInt64, name String,
    status LowCardinality(String), budget Float64,
    created_at DateTime64(3), updated_at DateTime64(3),
    _version UInt64, is_deleted UInt8 DEFAULT 0
) ENGINE = ReplacingMergeTree(_version, is_deleted)
ORDER BY (account_id, id)
SETTINGS clean_deleted_rows = 'Always';

CREATE MATERIALIZED VIEW IF NOT EXISTS campaign_mv TO campaign AS
SELECT id, account_id, name, status, budget, created_at, updated_at,
       __ts_ms * 1000000 + __source_pos AS _version,
       if(__deleted = 'true', 1, 0) AS is_deleted
FROM campaign_raw;

CREATE OR REPLACE VIEW campaign_latest AS
SELECT id, account_id, name, status, budget, created_at, updated_at, _version, is_deleted
FROM (
    SELECT id,
           any(account_id)           AS account_id,
           argMax(name, _ver)        AS name,
           argMax(status, _ver)      AS status,
           argMax(budget, _ver)      AS budget,
           argMax(created_at, _ver)  AS created_at,
           argMax(updated_at, _ver)  AS updated_at,
           max(_ver)                 AS _version,
           argMax(is_deleted, _ver)  AS is_deleted
    FROM (SELECT id, account_id, name, status, budget, created_at, updated_at,
                 _version AS _ver, is_deleted FROM campaign)
    GROUP BY id
)
WHERE is_deleted = 0;
```

**Production** — add the same DDL (with `ON CLUSTER '{cluster}'` and `ReplicatedReplacingMergeTree`) to the `cdc_schema.sql` block in `aws/k8s/20-clickhouse.yaml`, then apply:
```bash
kubectl apply -f aws/k8s/20-clickhouse.yaml
```

### Step 3 — Update connector configs

Edit `connectors/local/debezium-mysql.json` (and `connectors/prod/debezium-mysql.json` for production):
```json
"table.include.list": "marketing.account,marketing.audience,marketing.campaign"
```

Edit `connectors/local/clickhouse-sink.json` (and `connectors/prod/clickhouse-sink.json` for production):
```json
"topics.regex": "mysqla\\.marketing\\.(account|audience|campaign)",
"topic2TableMap": "mysqla.marketing.account=account_raw,mysqla.marketing.audience=audience_raw,mysqla.marketing.campaign=campaign_raw"
```

### Step 4 — Apply

**Local:**
```bash
make reregister
```

**Production:**
```bash
kubectl apply -f aws/k8s/30-connect-config.yaml
kubectl -n cdc delete job register-connectors --ignore-not-found
kubectl apply -f aws/k8s/50-register-connectors-job.yaml
```

### Backfill existing data (if the table already has rows)

If `campaign` already has data in MySQL before the connector was registered, trigger an incremental snapshot:

```bash
# Local
make mysql
```
```sql
INSERT INTO marketing.debezium_signal (id, type, data) VALUES
  ('backfill-campaign-1', 'execute-snapshot',
   '{"data-collections": ["marketing.campaign"], "type": "INCREMENTAL"}');
```

Debezium will backfill the table in chunks while streaming continues — no downtime.

---

## Scaling beyond 50k writes/s

The default single-node setup handles ~5–10k writes/s comfortably. Above that, the bottleneck is Debezium's single-threaded binlog reader. Here's how to scale each layer.

### The bottleneck map

```
MySQL binlog → [Debezium, 1 thread] → Kafka → [Sink, N tasks] → ClickHouse
     ↑                ↑                  ↑              ↑              ↑
 source limit    main bottleneck    partition limit  parallelism   handles millions/s
```

### Fix 1 — Increase Kafka partitions (immediate win)

More partitions = more parallel sink tasks. Default is 1 partition per topic.

**Local** — add to `connectors/local/debezium-mysql.json`:
```json
"topic.creation.default.partitions": "6",
"topic.creation.default.replication.factor": "1"
```

**Production** — same config, but set `replication.factor` to `3` (matches MSK broker count):
```json
"topic.creation.default.partitions": "6",
"topic.creation.default.replication.factor": "3"
```

Then increase sink tasks to match:
```json
"tasks.max": "6"
```

Apply with `make reregister` (local) or re-run the register Job (production).

### Fix 2 — Point Debezium at a MySQL read replica

Debezium reads the binlog — doing this on the primary adds replication lag pressure. Use a read replica instead.

**Local** — not applicable (single MySQL instance).

**Production** — create an RDS read replica and update the Debezium connector config in `aws/k8s/30-connect-config.yaml`:
```json
"database.hostname": "${file:/etc/secrets/mysql/replica-host:host}",
```

Add `replica-host` to the `mysql-debezium` ExternalSecret and Secrets Manager entry.

### Fix 3 — Shard MySQL (for > 100k writes/s)

One MySQL instance + one Debezium connector has a hard ceiling around 50–80k writes/s. Above that, shard MySQL and run one Debezium connector per shard with a different `topic.prefix`:

```
MySQL shard 0 → Debezium (prefix: mysqla0) → Kafka topics: mysqla0.marketing.*
MySQL shard 1 → Debezium (prefix: mysqla1) → Kafka topics: mysqla1.marketing.*
```

Each shard's topics flow into the same ClickHouse tables via separate sink connectors. ClickHouse handles the merge transparently.

**Local** — add a second MySQL service and second Debezium connector JSON to `connectors/`:
```json
// connectors/debezium-mysql-shard1.json
{
  "name": "mysql-source-marketing-shard1",
  "config": {
    "topic.prefix": "mysqla1",
    "database.hostname": "mysql-shard1",
    "database.server.id": "184055",
    ...
  }
}
```

**Production** — add a second `ExternalSecret` for the replica credentials and a second connector JSON in the `cdc-connectors` ConfigMap.

### Fix 4 — Scale Kafka Connect workers

More Connect pods = more parallel task execution.

**Local** — not practical (single-node Kafka).

**Production** — increase replicas in `aws/k8s/40-connect-statefulset.yaml`:
```yaml
spec:
  replicas: 4   # was 2
```
```bash
kubectl apply -f aws/k8s/40-connect-statefulset.yaml
```

Connect automatically rebalances tasks across the new workers.

### Fix 5 — Scale ClickHouse (for query pressure, not write pressure)

ClickHouse write throughput is rarely the bottleneck — it batches inserts internally and handles millions of rows/s on a single node. If query performance degrades under analyst load, add shards:

In `aws/k8s/20-clickhouse.yaml`:
```yaml
clusters:
  - name: "cdc"
    layout:
      shardsCount: 2    # was 1
      replicasCount: 2
```

Then recreate tables as `Distributed` engine on top of the sharded `ReplicatedReplacingMergeTree` tables. This is a schema migration — plan for a maintenance window.

### Scaling summary

| Throughput | Action |
|---|---|
| < 10k writes/s | Default config — no changes needed |
| 10–50k writes/s | Increase partitions to 6, `tasks.max` to 6, point Debezium at read replica |
| 50–100k writes/s | All of the above + scale Connect to 4 replicas |
| > 100k writes/s | Shard MySQL, run one Debezium connector per shard |
| Query slowness | Add ClickHouse shards or increase replica count |
