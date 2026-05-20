# EBS snapshot policy for ClickHouse data volumes.
# Takes daily snapshots of all EBS volumes tagged as ClickHouse PVCs in the cdc namespace.
# Retains 7 daily + 4 weekly snapshots — covers the 30-day hot tier window.
#
# Recovery procedure:
#   1. Find the latest snapshot: aws ec2 describe-snapshots --filters Name=tag:Project,Values=<project>
#   2. Create a new EBS volume from the snapshot in the same AZ
#   3. Create a PV/PVC pointing at the new volume
#   4. Delete the failed ClickHouse pod — operator will reschedule it onto the new PVC

# ── IAM role for DLM (Data Lifecycle Manager) ─────────────────────────────────

resource "aws_iam_role" "dlm" {
  name = "${local.name_prefix}-dlm"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "dlm.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "dlm" {
  role       = aws_iam_role.dlm.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonDLMServiceRole"
}

# ── Snapshot lifecycle policy ──────────────────────────────────────────────────

resource "aws_dlm_lifecycle_policy" "clickhouse_ebs" {
  description        = "Daily EBS snapshots for ClickHouse data volumes in namespace: cdc"
  execution_role_arn = aws_iam_role.dlm.arn
  state              = "ENABLED"
  tags               = local.common_tags

  policy_details {
    resource_types = ["VOLUME"]

    # Target all EBS volumes that Kubernetes created for PVCs in the cdc namespace.
    # EKS automatically tags PVC-backed volumes with these tags.
    target_tags = {
      "kubernetes.io/created-for/pvc/namespace" = "cdc"
    }

    schedule {
      name = "daily-7-day-retention"

      create_rule {
        interval      = 24
        interval_unit = "HOURS"
        times         = ["03:00"]   # 3 AM UTC — low-traffic window
      }

      retain_rule {
        count = var.ebs_snapshot_daily_retention
      }

      tags_to_add = merge(local.common_tags, {
        SnapshotType = "daily"
        AutoCreated  = "true"
      })

      copy_tags = true
    }

    schedule {
      name = "weekly-4-week-retention"

      create_rule {
        interval      = 168   # 7 days in hours
        interval_unit = "HOURS"
        times         = ["04:00"]
      }

      retain_rule {
        count = var.ebs_snapshot_weekly_retention
      }

      tags_to_add = merge(local.common_tags, {
        SnapshotType = "weekly"
        AutoCreated  = "true"
      })

      copy_tags = true
    }
  }
}
