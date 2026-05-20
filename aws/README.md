# AWS deployment

EKS workload + MSK (IAM auth) + Altinity ClickHouse Operator + Secrets Manager via External Secrets.

```
                                  AWS
   ┌────────────────────────────────────────────────────────────────┐
   │                                                                │
   │   ┌──────────┐    SASL_SSL/IAM    ┌─────────────────────────┐  │
   │   │  RDS or  │◀────binlog────────▶│  EKS namespace: cdc     │  │
   │   │  external│                    │                         │  │
   │   │  MySQL   │                    │  ┌───────────────────┐  │  │
   │   └──────────┘                    │  │ Kafka Connect     │  │  │
   │                                   │  │ (2 replicas, IRSA)│  │  │
   │   ┌──────────┐                    │  └─────────┬─────────┘  │  │
   │   │  MSK     │◀───SASL_SSL/IAM────┤            │            │  │
   │   │  3 brkr  │                    │            ▼            │  │
   │   └──────────┘                    │  ┌───────────────────┐  │  │
   │                                   │  │ ClickHouse 1s/2r  │  │  │
   │   ┌──────────────────┐            │  │ + Keeper 3-node   │  │  │
   │   │ Secrets Manager  │◀──ESO──────┤  │ (Altinity oprtr)  │  │  │
   │   │ mysql/clickhouse │            │  └───────────────────┘  │  │
   │   └──────────────────┘            │                         │  │
   │                                   └─────────────────────────┘  │
   │                                                                │
   └────────────────────────────────────────────────────────────────┘
```

## Prerequisites (one-time, cluster-wide)

These are *not* installed by this project — they're standard cluster-level infrastructure that other workloads share:

1. **An EKS cluster with an OIDC provider configured** (needed for IRSA).
2. **[Altinity ClickHouse Operator](https://github.com/Altinity/clickhouse-operator)** — runs ClickHouse and Keeper:
   ```bash
   kubectl apply -f https://raw.githubusercontent.com/Altinity/clickhouse-operator/master/deploy/operator/clickhouse-operator-install-bundle.yaml
   ```
3. **[External Secrets Operator](https://external-secrets.io/latest/introduction/getting-started/)** — projects Secrets Manager values into k8s Secrets:
   ```bash
   helm repo add external-secrets https://charts.external-secrets.io
   helm install external-secrets external-secrets/external-secrets -n external-secrets --create-namespace
   ```
4. A **`ClusterSecretStore`** named `aws-secrets-manager` pointing at SM in the same region — see [example](https://external-secrets.io/latest/provider/aws-secrets-manager/). It needs IAM permissions via either node-role or a dedicated IRSA on the ESO controller.

## Bring-up order

### 1. Provision infra with Terraform

```bash
cd aws/terraform
cp terraform.tfvars.example terraform.tfvars
# edit terraform.tfvars: vpc_id, subnet_ids, eks_cluster_name, mysql endpoint, etc.

export TF_VAR_mysql_debezium_password='<strong>'
export TF_VAR_clickhouse_password='<strong>'

terraform init
terraform apply
```

`terraform output -json summary` returns the values you need for the k8s side.

### 2. Build & push the Connect image

```bash
docker buildx build --platform linux/amd64 \
  -t <YOUR_REGISTRY>/cdc-connect:2.7 \
  -f aws/docker/Dockerfile.connect \
  --push .
```

### 3. Patch k8s manifests with the Terraform outputs

Edit `aws/k8s/30-connect-config.yaml`:
- `serviceAccount.metadata.annotations["eks.amazonaws.com/role-arn"]` ← `connect_iam_role_arn`
- `ExternalSecret.spec.data[*].remoteRef.key` ← match the Secrets Manager names (`<project>-<env>/mysql/debezium`, `<project>-<env>/clickhouse/cdc`)

Edit `aws/k8s/40-connect-statefulset.yaml`:
- `image:` ← `<YOUR_REGISTRY>/cdc-connect:2.7`
- `env.BOOTSTRAP_SERVERS.value` ← `msk_bootstrap_brokers_sasl_iam`

(A `kustomize` overlay per environment is cleaner long-term; this scaffold uses a single base layer for clarity.)

### 4. Apply

```bash
kubectl apply -k aws/k8s/
```

Order of operations the operators handle for you:
1. Namespace `cdc` created.
2. `ClickHouseKeeperInstallation` → Keeper StatefulSet rolls out (~2 min).
3. `ClickHouseInstallation` → ClickHouse StatefulSet rolls out + CREATE TABLE statements run (~3 min).
4. `ExternalSecret` resources populate `Secret/mysql-debezium` and `Secret/clickhouse-cdc`.
5. Connect StatefulSet starts (2 replicas), mounts secrets, joins the consumer group.
6. `register-connectors` Job PUTs both connectors via REST. The MySQL connector snapshots the configured tables (one-time) and starts streaming.

### 5. Watch it work

```bash
kubectl -n cdc get pods,statefulsets,jobs

# Connect status
kubectl -n cdc port-forward svc/connect-rest 8083:8083
curl localhost:8083/connectors/mysql-source-marketing/status | jq

# ClickHouse query
kubectl -n cdc exec -it chi-cdc-cdc-0-0-0 -- clickhouse-client --user cdc --password '<pw>' \
  --query "SELECT count() FROM cdc.audience_latest"
```

## Editing connector configs

The two connector JSONs live inline in the `cdc-connectors` ConfigMap (`aws/k8s/30-connect-config.yaml`). To change them:

```bash
$EDITOR aws/k8s/30-connect-config.yaml          # edit the .data fields
kubectl apply -f aws/k8s/30-connect-config.yaml # updates the ConfigMap
kubectl -n cdc delete job register-connectors --ignore-not-found
kubectl apply -f aws/k8s/50-register-connectors-job.yaml
```

The Job uses `PUT /connectors/<name>/config`, which is idempotent — re-running upserts.

## Onboarding a new MySQL table

1. Add the new table to `table.include.list` in the source connector JSON (ConfigMap).
2. Add a matching `<name>_raw` + `<name>` + materialized view in the `cdc_schema.sql` block of `20-clickhouse.yaml` (or run the DDL directly via `clickhouse-client`).
3. Re-apply: `kubectl apply -f aws/k8s/30-connect-config.yaml && kubectl apply -f aws/k8s/20-clickhouse.yaml && kubectl -n cdc delete job register-connectors && kubectl apply -f aws/k8s/50-register-connectors-job.yaml`.

If the table existed in MySQL *before* the connector was registered, the initial snapshot won't include it — trigger an incremental snapshot:

```sql
INSERT INTO marketing.debezium_signal (id, type, data) VALUES
  ('backfill-newtable-1', 'execute-snapshot',
   '{"data-collections": ["marketing.newtable"], "type": "INCREMENTAL"}');
```

## Failure mode → recovery

| Symptom | Likely cause | Fix |
|---|---|---|
| Connect pod CrashLoopBackOff with `Unable to login: AWS_MSK_IAM` | IRSA role not attached, or missing kafka-cluster permissions | Verify ServiceAccount annotation matches `terraform output connect_iam_role_arn`; restart pod after fixing. |
| `register-connectors` Job fails with `404` from REST | Connect not ready yet | Job restarts on `OnFailure`; if it exhausts `backoffLimit`, delete & re-apply. |
| Sink stops after a bad message | DLQ topic captured it (`cdc.dlq.clickhouse`) | Inspect with `kafka-console-consumer` against MSK; fix mapping; replay manually. |
| ClickHouse `Code: 999, Coordination::Exception` | Keeper quorum lost | `kubectl -n cdc rollout restart sts/chk-keeper-keeper-0`; check all 3 replicas come back. |
| Snapshot taking forever on a huge table | Default `snapshot.fetch.size=10240` | Edit ConfigMap to add `snapshot.fetch.size=100000` and `snapshot.chunk.size` for incremental; re-register. |

## Decommission

```bash
kubectl delete -k aws/k8s/
cd aws/terraform && terraform destroy
```

`terraform destroy` will refuse if the MSK cluster has data MSK considers protected — that's expected. Drop topics first or set `prevent_destroy=false` in the resource.
