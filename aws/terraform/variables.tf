variable "region" {
  type        = string
  description = "AWS region."
  default     = "us-east-1"
}

variable "project_name" {
  type        = string
  description = "Short project identifier used as a prefix for all resource names."
  default     = "cdc-mysql-ch"
}

variable "environment" {
  type        = string
  description = "Environment tag, e.g., dev / staging / prod."
}

# Networking — assume the user already has a VPC and private subnets.
variable "vpc_id" {
  type        = string
  description = "VPC where MSK brokers will be deployed (and where EKS already lives)."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "List of three private subnet IDs, one per AZ, that MSK will use."

  validation {
    condition     = length(var.private_subnet_ids) == 3
    error_message = "MSK requires exactly three subnets, one per AZ."
  }
}

variable "client_security_group_ids" {
  type        = list(string)
  description = "Security groups that should be permitted to talk to MSK (the EKS nodes' SG, typically)."
  default     = []
}

# EKS / IRSA
variable "eks_cluster_name" {
  type        = string
  description = "EKS cluster name. Used to look up the OIDC provider for IRSA."
}

variable "k8s_namespace" {
  type        = string
  description = "Kubernetes namespace where Kafka Connect runs."
  default     = "cdc"
}

variable "k8s_service_account" {
  type        = string
  description = "Kubernetes ServiceAccount name used by the Connect StatefulSet."
  default     = "cdc-connect"
}

# MSK
variable "kafka_version" {
  type        = string
  default     = "3.7.x"
}

variable "broker_instance_type" {
  type        = string
  default     = "kafka.m5.large"
}

variable "broker_count" {
  type        = number
  default     = 3

  validation {
    condition     = var.broker_count >= 3 && var.broker_count % length([1, 2, 3]) == 0
    error_message = "broker_count must be a multiple of 3 (one broker per AZ)."
  }
}

variable "broker_ebs_volume_gb" {
  type        = number
  default     = 200
}

# Secrets — values are *placeholders* set at apply time. Rotate via the AWS console / CLI.
variable "mysql_endpoint" {
  type        = string
  description = "Host:port of the source MySQL (RDS endpoint or external)."
}

variable "mysql_debezium_username" {
  type        = string
  default     = "debezium"
}

variable "mysql_debezium_password" {
  type        = string
  sensitive   = true
  description = "Password for the Debezium replication user. Set via TF_VAR_mysql_debezium_password or terraform.tfvars."
}

variable "clickhouse_endpoint" {
  type        = string
  description = "Hostname of the ClickHouse service inside the cluster (e.g., clickhouse-cdc.cdc.svc.cluster.local)."
  default     = "clickhouse-cdc.cdc.svc.cluster.local"
}

variable "clickhouse_username" {
  type        = string
  default     = "cdc"
}

variable "clickhouse_password" {
  type        = string
  sensitive   = true
  description = "ClickHouse password. Set via TF_VAR_clickhouse_password or terraform.tfvars."
}

variable "extra_tags" {
  type        = map(string)
  description = "Additional tags merged into every resource."
  default     = {}
}

# ── Tiered storage ─────────────────────────────────────────────────────────────

variable "hot_to_cold_days" {
  type        = number
  default     = 30
  description = "Days after which ClickHouse moves data parts from hot EBS to cold S3."
}

variable "cold_to_glacier_days" {
  type        = number
  default     = 180
  description = "Days after which S3 objects are transitioned to S3 Glacier IR (even cheaper, instant retrieval)."
}

# ── Backup ─────────────────────────────────────────────────────────────────────

variable "ebs_snapshot_daily_retention" {
  type        = number
  default     = 7
  description = "Number of daily EBS snapshots to retain for ClickHouse volumes."
}

variable "ebs_snapshot_weekly_retention" {
  type        = number
  default     = 4
  description = "Number of weekly EBS snapshots to retain for ClickHouse volumes."
}
