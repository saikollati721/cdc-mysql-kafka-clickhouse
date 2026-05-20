output "msk_bootstrap_brokers_sasl_iam" {
  description = "Bootstrap brokers for SASL/IAM auth. Set this as BOOTSTRAP_SERVERS in the Connect deployment."
  value       = aws_msk_cluster.this.bootstrap_brokers_sasl_iam
}

output "msk_zookeeper_connect_string" {
  description = "ZK connect string (only used if you need the legacy admin tools)."
  value       = aws_msk_cluster.this.zookeeper_connect_string
}

output "msk_cluster_arn" {
  value = aws_msk_cluster.this.arn
}

output "connect_iam_role_arn" {
  description = "Annotate the Connect ServiceAccount with this ARN (eks.amazonaws.com/role-arn=...)."
  value       = aws_iam_role.connect.arn
}

output "mysql_secret_arn" {
  value = aws_secretsmanager_secret.mysql.arn
}

output "clickhouse_secret_arn" {
  value = aws_secretsmanager_secret.clickhouse.arn
}

output "summary" {
  description = "Copy these into aws/k8s/30-connect-config.yaml ConfigMap and ExternalSecret manifests."
  value = {
    bootstrap_servers      = aws_msk_cluster.this.bootstrap_brokers_sasl_iam
    connect_role_arn       = aws_iam_role.connect.arn
    mysql_secret_name      = aws_secretsmanager_secret.mysql.name
    clickhouse_secret_name = aws_secretsmanager_secret.clickhouse.name
    clickhouse_role_arn    = aws_iam_role.clickhouse.arn
    cold_storage_bucket    = aws_s3_bucket.clickhouse_cold.bucket
  }
}

output "clickhouse_iam_role_arn" {
  description = "Annotate the ClickHouse ServiceAccount with this ARN for S3 cold storage access."
  value       = aws_iam_role.clickhouse.arn
}

output "cold_storage_bucket" {
  description = "S3 bucket name for ClickHouse cold tier. Used in 20-clickhouse.yaml storage config."
  value       = aws_s3_bucket.clickhouse_cold.bucket
}

output "cold_storage_bucket_arn" {
  value = aws_s3_bucket.clickhouse_cold.arn
}

output "ebs_snapshot_policy_arn" {
  description = "DLM lifecycle policy ARN for ClickHouse EBS snapshots."
  value       = aws_dlm_lifecycle_policy.clickhouse_ebs.arn
}
