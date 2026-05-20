# Production Deployment Guide

CDC pipeline on AWS: MySQL (RDS) → MSK → Kafka Connect (EKS) → ClickHouse (EKS).

## Architecture

```
  RDS MySQL ──binlog──▶ Debezium (EKS) ──▶ MSK (3 brokers) ──▶ ClickHouse sink (EKS) ──▶ ClickHouse (EKS)
                                                                                                  │
                                                                                          Tabix UI (EKS)
                                                                                        (analytics team)
```

All credentials live in AWS Secrets Manager and are projected into pods via External Secrets Operator.
Connect authenticates to MSK using IAM (no passwords — IRSA role).

---

## Prerequisites (one-time, cluster-wide)

These are installed once per EKS cluster and shared across workloads.

### 1. EKS with OIDC provider

Your EKS cluster must have an OIDC provider configured (required for IRSA):

```bash
eksctl utils associate-iam-oidc-provider \
  --cluster <your-cluster> \
  --region us-east-1 \
  --approve
```

### 2. Altinity ClickHouse Operator

Manages ClickHouse and Keeper StatefulSets via CRDs:

```bash
kubectl apply -f https://raw.githubusercontent.com/Altinity/clickhouse-operator/master/deploy/operator/clickhouse-operator-install-bundle.yaml
```

Verify:
```bash
kubectl get pods -n kube-system | grep clickhouse-operator
```

### 3. External Secrets Operator

Projects Secrets Manager values into Kubernetes Secrets:

```bash
helm repo add external-secrets https://charts.external-secrets.io
helm install external-secrets external-secrets/external-secrets \
  -n external-secrets --create-namespace
```

### 4. ClusterSecretStore

Create a `ClusterSecretStore` named `aws-secrets-manager` pointing at Secrets Manager.
The ESO controller needs `secretsmanager:GetSecretValue` on your secrets (attach via node role or ESO's own IRSA).

```yaml
# cluster-secret-store.yaml
apiVersion: external-secrets.io/v1beta1
kind: ClusterSecretStore
metadata:
  name: aws-secrets-manager
spec:
  provider:
    aws:
      service: SecretsManager
      region: us-east-1
      auth:
        jwt:
          serviceAccountRef:
            name: external-secrets
            namespace: external-secrets
```

```bash
kubectl apply -f cluster-secret-store.yaml
```

### 5. AWS Load Balancer Controller (for analytics UI access)

Required only if you want to expose the ClickHouse UI via an internal ALB:

```bash
helm repo add eks https://aws.github.io/eks-charts
helm install aws-load-balancer-controller eks/aws-load-balancer-controller \
  -n kube-system \
  --set clusterName=<your-cluster>
```

---

## Step 1 — Provision infrastructure with Terraform

```bash
cd aws/terraform
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars` with your real values:

```hcl
region       = "us-east-1"
project_name = "cdc-mysql-ch"
environment  = "prod"

vpc_id             = "vpc-xxxxxxxxxxxxxxxxx"
private_subnet_ids = ["subnet-aaa", "subnet-bbb", "subnet-ccc"]  # one per AZ

client_security_group_ids = ["sg-xxxxxxxxxxxxxxxxx"]  # EKS worker node SG

eks_cluster_name = "your-eks-cluster"

mysql_endpoint          = "your-rds.cluster-xxxx.us-east-1.rds.amazonaws.com:3306"
mysql_debezium_username = "debezium"

clickhouse_endpoint = "clickhouse-cdc.cdc.svc.cluster.local"
clickhouse_username = "cdc"
```

Set passwords via environment variables (never in tfvars):

```bash
export TF_VAR_mysql_debezium_password='<strong-password>'
export TF_VAR_clickhouse_password='<strong-password>'
```

Apply:

```bash
terraform init
terraform apply
```

Note the outputs — you'll need them in the next steps:

```bash
terraform output -json summary
# {
#   "bootstrap_servers": "b-1.xxx.kafka.us-east-1.amazonaws.com:9098,...",
#   "connect_role_arn": "arn:aws:iam::123456789:role/cdc-mysql-ch-prod-connect",
#   "mysql_secret_name": "cdc-mysql-ch/prod/mysql/debezium",
#   "clickhouse_secret_name": "cdc-mysql-ch/prod/clickhouse/cdc"
# }
```

---

## Step 2 — Build and push the Connect image

The Connect image bundles Debezium + ClickHouse plugin + MSK IAM auth jar:

```bash
docker buildx build --platform linux/amd64 \
  -t <YOUR_REGISTRY>/cdc-connect:2.7.3 \
  -f aws/docker/Dockerfile.connect \
  --push .
```

Replace `<YOUR_REGISTRY>` with your ECR or other registry URL.

---

## Step 3 — Patch the Kubernetes manifests

### `aws/k8s/15-clickhouse-serviceaccount.yaml` — ClickHouse IRSA role

Replace the placeholder ARN with the Terraform output:

```yaml
annotations:
  eks.amazonaws.com/role-arn: arn:aws:iam::123456789:role/cdc-mysql-ch-prod-clickhouse
                              # ↑ from: terraform output clickhouse_iam_role_arn
```

### `aws/k8s/20-clickhouse.yaml` — S3 cold storage bucket

Replace the two placeholders in `storage_config.xml`:

```xml
<endpoint>https://REPLACE_WITH_COLD_BUCKET.s3.REPLACE_WITH_AWS_REGION.amazonaws.com/data/</endpoint>
```

Get the values from Terraform:

```bash
terraform output cold_storage_bucket   # → cdc-mysql-ch-prod-clickhouse-cold
# region is whatever you set in terraform.tfvars
```

Result:
```xml
<endpoint>https://cdc-mysql-ch-prod-clickhouse-cold.s3.us-east-1.amazonaws.com/data/</endpoint>
```

### `aws/k8s/30-connect-config.yaml` — ServiceAccount IAM role

Replace the placeholder ARN with the Terraform output:

```yaml
annotations:
  eks.amazonaws.com/role-arn: arn:aws:iam::123456789:role/cdc-mysql-ch-prod-connect
                              # ↑ from: terraform output connect_iam_role_arn
```

### `aws/k8s/40-connect-statefulset.yaml` — Image and MSK brokers

```yaml
image: <YOUR_REGISTRY>/cdc-connect:2.7.3   # ← your registry

env:
  - name: BOOTSTRAP_SERVERS
    value: "b-1.xxx.kafka.us-east-1.amazonaws.com:9098,..."
    # ↑ from: terraform output msk_bootstrap_brokers_sasl_iam
```

### `aws/k8s/20-clickhouse.yaml` — ClickHouse password

The default password hash is a placeholder. Generate a real one:

```bash
echo -n 'your-strong-password' | sha256sum | awk '{print $1}'
```

Replace in the manifest:

```yaml
users:
  cdc/password_sha256_hex: "<output-of-sha256sum>"
```

Or rotate it after deploy via SQL:

```sql
ALTER USER cdc IDENTIFIED WITH sha256_password BY 'your-strong-password';
```

---

## Step 4 — Deploy

```bash
kubectl apply -k aws/k8s/
```

Watch the rollout:

```bash
kubectl -n cdc get pods -w
```

Expected sequence (~5 minutes total):
1. `cdc` namespace created
2. `chk-keeper-*` pods (3) come up — Keeper quorum
3. `chi-cdc-*` pods (2) come up — ClickHouse replicas, DDL runs automatically
4. `mysql-debezium` and `clickhouse-cdc` Secrets populated by ESO
5. `connect-*` pods (2) come up, mount secrets, join consumer group
6. `register-connectors` Job runs — POSTs both connectors, Debezium snapshots MySQL

---

## Step 5 — Verify

### Check connector status

```bash
kubectl -n cdc port-forward svc/connect-rest 8083:8083 &

curl -s localhost:8083/connectors/mysql-source-marketing/status | jq .
curl -s localhost:8083/connectors/clickhouse-sink-marketing/status | jq .
```

Both should show `"state": "RUNNING"` for connector and all tasks.

### Query ClickHouse

```bash
kubectl -n cdc exec -it chi-cdc-cdc-0-0-0 -- \
  clickhouse-client --user cdc --password '<your-password>' \
  --query "SELECT count() FROM cdc.audience_latest"
```

### Check DLQ

```bash
kubectl -n cdc exec -it <kafka-pod> -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server <msk-brokers> \
  --topic cdc.dlq.clickhouse \
  --from-beginning --max-messages 10 \
  --timeout-ms 3000
```

---

## ClickHouse UI — Tabix

### Local (already in docker-compose)

After `make up`, open **http://localhost:8080**

Connection settings in Tabix:
- Name: `local-cdc`
- HTTP: `http://localhost:8123`
- Login: `cdc`
- Password: `cdc_pwd_local` (from `.env`)

### Production (analytics team access)

The UI is deployed as `Deployment/clickhouse-ui` in the `cdc` namespace.

**Option A — Port-forward (individual access)**

```bash
kubectl -n cdc port-forward svc/clickhouse-ui 8888:80
# open http://localhost:8080
# connect to: http://clickhouse-cdc.cdc.svc.cluster.local:8123
```

**Option B — Internal ALB (team access, VPN required)**

Uncomment the `Ingress` block at the bottom of `aws/k8s/60-clickhouse-ui.yaml`, fill in:
- `alb.ingress.kubernetes.io/certificate-arn` — your ACM cert ARN
- `host` — your internal DNS name (e.g. `clickhouse.internal.yourcompany.com`)

Then apply:
```bash
kubectl apply -f aws/k8s/60-clickhouse-ui.yaml
```

The ALB is `scheme: internal` — only reachable from within the VPC (VPN users).

Analytics team connection settings:
- URL: `https://clickhouse.internal.yourcompany.com`
- HTTP endpoint: `http://clickhouse-cdc.cdc.svc.cluster.local:8123`
- Login: `cdc` (read-only user recommended — see below)

**Creating a read-only user for the analytics team**

```sql
-- Run via clickhouse-client on any replica
CREATE USER analytics IDENTIFIED WITH sha256_password BY 'analytics-password';
GRANT SELECT ON cdc.* TO analytics;
-- They should only query the _latest views:
-- cdc.audience_latest, cdc.account_latest
```

---

## Enabling tiered storage TTL (post-deploy)

After the stack is up and ClickHouse is healthy, enable automatic data movement to S3:

```bash
kubectl -n cdc exec -it chi-cdc-cdc-0-0-0 -- \
  clickhouse-client --user cdc --password '<your-password>'
```

```sql
-- Move data older than 30 days to S3 cold tier automatically
ALTER TABLE cdc.account
  MODIFY TTL updated_at + INTERVAL 30 DAY TO VOLUME 'cold';

ALTER TABLE cdc.audience
  MODIFY TTL updated_at + INTERVAL 30 DAY TO VOLUME 'cold';
```

After this, ClickHouse will:
- Keep recent data (< 30 days) on fast EBS
- Automatically move older parts to S3 (cheap, still queryable)
- S3 objects older than 180 days transition to Glacier IR (even cheaper)

Analysts query everything with the same SQL — no change needed on their end:

```sql
-- This transparently reads from both EBS and S3
SELECT * FROM cdc.audience_latest WHERE created_at > '2024-01-01';
```

---

## Disaster recovery

### Scenario 1 — Pod crash / node failure (most common)

Nothing to do. The Altinity operator detects the failure and restarts the pod automatically. The EBS volume reattaches. Recovery time: 1–3 minutes, zero data loss.

### Scenario 2 — One replica's EBS volume lost

The surviving replica has all the data. Delete the failed pod and let the operator recreate it with a fresh PVC. ClickHouse resyncs from the surviving replica via Keeper.

```bash
kubectl -n cdc delete pod chi-cdc-cdc-0-0-0   # operator recreates it
# watch resync progress:
kubectl -n cdc logs chi-cdc-cdc-0-0-0 -f | grep -i "replica\|sync\|fetch"
```

### Scenario 3 — Both replicas lost (restore from EBS snapshot)

```bash
# 1. Find the latest snapshot
aws ec2 describe-snapshots \
  --filters "Name=tag:Project,Values=cdc-mysql-ch" "Name=tag:SnapshotType,Values=daily" \
  --query 'sort_by(Snapshots, &StartTime)[-1].[SnapshotId,StartTime,VolumeSize]' \
  --output table

# 2. Create a new EBS volume from the snapshot (must be in same AZ as the pod)
aws ec2 create-volume \
  --snapshot-id snap-xxxxxxxxxxxxxxxxx \
  --availability-zone us-east-1a \
  --volume-type gp3 \
  --tag-specifications 'ResourceType=volume,Tags=[{Key=restored-from,Value=snapshot}]'

# 3. Create a PersistentVolume pointing at the new EBS volume
kubectl apply -f - <<EOF
apiVersion: v1
kind: PersistentVolume
metadata:
  name: clickhouse-data-restored
spec:
  capacity:
    storage: 100Gi
  accessModes: [ReadWriteOnce]
  awsElasticBlockStore:
    volumeID: vol-xxxxxxxxxxxxxxxxx   # new volume ID from step 2
    fsType: ext4
  persistentVolumeReclaimPolicy: Retain
EOF

# 4. Patch the PVC to bind to the restored PV, then restart the pod
# The operator will pick up the new PVC on next reconciliation
```

After restoring hot data (< 30 days) from snapshots, cold data on S3 is already there — ClickHouse picks it up automatically since `storage_config.xml` points to the same bucket.

### Scenario 4 — Full cluster rebuild

```bash
# 1. Recreate AWS infrastructure
cd aws/terraform && terraform apply

# 2. Redeploy everything
kubectl apply -k aws/k8s/

# 3. Restore EBS snapshots for hot data (see Scenario 3 above)

# 4. Cold data on S3 is automatically available — same bucket, same config

# 5. Re-register connectors — MSK retains 7 days of messages
#    The sink will replay and fill any gap in hot data
kubectl -n cdc delete job register-connectors --ignore-not-found
kubectl apply -f aws/k8s/50-register-connectors-job.yaml

# 6. Re-enable TTL (see "Enabling tiered storage TTL" section above)
```

### Recovery time objectives

| Scenario | Data loss | Recovery time |
|---|---|---|
| Pod crash | None | 1–3 min (automatic) |
| One replica EBS lost | None | 5–30 min (automatic resync) |
| Both replicas lost, snapshots exist | Up to 24h of hot data | 30–60 min |
| Both replicas lost, no snapshots | Up to 30 days of hot data | 30–60 min (cold data safe on S3) |
| Full cluster rebuild | Up to 24h of hot data | 1–2 hours |

---

## Updating connector configs

Connector JSON lives in the `cdc-connectors` ConfigMap (`aws/k8s/30-connect-config.yaml`).

```bash
# 1. Edit the ConfigMap
$EDITOR aws/k8s/30-connect-config.yaml

# 2. Apply the ConfigMap
kubectl apply -f aws/k8s/30-connect-config.yaml

# 3. Re-run the registration Job (idempotent PUT)
kubectl -n cdc delete job register-connectors --ignore-not-found
kubectl apply -f aws/k8s/50-register-connectors-job.yaml
```

---

## Adding a new MySQL table

1. Add the table to `table.include.list` in the source connector JSON (ConfigMap)
2. Add the 4 ClickHouse objects to `cdc_schema.sql` in `20-clickhouse.yaml`:
   ```sql
   CREATE TABLE IF NOT EXISTS cdc.<table>_raw ON CLUSTER '{cluster}' (...) ENGINE = Null;
   CREATE TABLE IF NOT EXISTS cdc.<table> ON CLUSTER '{cluster}' (...) ENGINE = ReplicatedReplacingMergeTree(...);
   CREATE MATERIALIZED VIEW IF NOT EXISTS cdc.<table>_mv ON CLUSTER '{cluster}' TO cdc.<table> AS SELECT ...;
   CREATE OR REPLACE VIEW cdc.<table>_latest ON CLUSTER '{cluster}' AS SELECT ... WHERE is_deleted = 0;
   ```
3. Apply both files and re-run the Job (see above)
4. If the table already has data in MySQL, trigger a backfill:
   ```sql
   INSERT INTO marketing.debezium_signal (id, type, data) VALUES
     ('backfill-<table>-1', 'execute-snapshot',
      '{"data-collections": ["marketing.<table>"], "type": "INCREMENTAL"}');
   ```

---

## Failure recovery

| Symptom | Cause | Fix |
|---|---|---|
| Connect pod `CrashLoopBackOff`, `Unable to login: AWS_MSK_IAM` | IRSA role not attached | Verify ServiceAccount annotation matches `terraform output connect_iam_role_arn`; restart pod |
| `register-connectors` Job fails with 404 | Connect not ready | Job retries automatically (`backoffLimit: 5`); if exhausted, delete and re-apply |
| Messages in `cdc.dlq.clickhouse` | Bad message schema | Inspect with `kafka-console-consumer`, fix and republish to original topic |
| ClickHouse `Code: 999, Coordination::Exception` | Keeper quorum lost | `kubectl -n cdc rollout restart sts/chk-keeper-keeper`; wait for all 3 replicas |
| Sink tasks FAILED, `Connection to ClickHouse is not active` | ClickHouse restarted, sink started too early | `curl -X POST localhost:8083/connectors/clickhouse-sink-marketing/tasks/0/restart` |
| Snapshot taking very long on large table | Default fetch size too small | Add `"snapshot.fetch.size": "100000"` to source connector config and re-register |

---

## Decommission

```bash
# Remove all K8s resources
kubectl delete -k aws/k8s/

# Destroy AWS infrastructure
cd aws/terraform
terraform destroy
```

> `terraform destroy` may fail if MSK has active connections. Disconnect all clients first,
> or set `prevent_destroy = false` on the MSK resource and retry.
