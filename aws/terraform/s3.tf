# S3 bucket for ClickHouse tiered (cold) storage.
# ClickHouse moves data parts older than `var.hot_to_cold_days` days here automatically.
# Analysts query cold data transparently — no separate query path needed.

resource "aws_s3_bucket" "clickhouse_cold" {
  bucket = "${local.name_prefix}-clickhouse-cold"
  tags   = local.common_tags
}

resource "aws_s3_bucket_versioning" "clickhouse_cold" {
  bucket = aws_s3_bucket.clickhouse_cold.id
  versioning_configuration {
    status = "Disabled"   # ClickHouse manages its own part files; versioning adds cost with no benefit
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "clickhouse_cold" {
  bucket = aws_s3_bucket.clickhouse_cold.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "aws:kms"
    }
    bucket_key_enabled = true   # reduces KMS request costs
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "clickhouse_cold" {
  bucket = aws_s3_bucket.clickhouse_cold.id

  rule {
    id     = "abort-incomplete-multipart"
    status = "Enabled"
    abort_incomplete_multipart_upload {
      days_after_initiation = 3
    }
  }

  rule {
    id     = "transition-to-glacier"
    status = "Enabled"
    transition {
      # Move S3 objects to Glacier after `cold_to_glacier_days` days for even cheaper storage.
      # Glacier retrieval takes minutes — acceptable for historical analyst queries.
      days          = var.cold_to_glacier_days
      storage_class = "GLACIER_IR"   # Instant Retrieval — no restore wait
    }
  }
}

resource "aws_s3_bucket_public_access_block" "clickhouse_cold" {
  bucket                  = aws_s3_bucket.clickhouse_cold.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ── IRSA role for ClickHouse pods ─────────────────────────────────────────────
# ClickHouse uses this role (via the pod's service account) to read/write S3.
# The Altinity operator sets the pod's service account automatically when you
# annotate the ServiceAccount (see 20-clickhouse.yaml serviceAccount section).

data "aws_iam_policy_document" "clickhouse_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = ["arn:${local.partition}:iam::${local.account_id}:oidc-provider/${local.oidc_issuer}"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer}:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_issuer}:sub"
      # Altinity operator creates pods under the chi-<name> service account in the cdc namespace
      values   = ["system:serviceaccount:${var.k8s_namespace}:clickhouse"]
    }
  }
}

resource "aws_iam_role" "clickhouse" {
  name               = "${local.name_prefix}-clickhouse"
  assume_role_policy = data.aws_iam_policy_document.clickhouse_assume.json
  tags               = local.common_tags
}

data "aws_iam_policy_document" "clickhouse_s3" {
  statement {
    sid    = "ColdStorageReadWrite"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:GetObjectAttributes",
    ]
    resources = ["${aws_s3_bucket.clickhouse_cold.arn}/*"]
  }

  statement {
    sid    = "ColdStorageList"
    effect = "Allow"
    actions = [
      "s3:ListBucket",
      "s3:GetBucketLocation",
    ]
    resources = [aws_s3_bucket.clickhouse_cold.arn]
  }
}

resource "aws_iam_policy" "clickhouse_s3" {
  name   = "${local.name_prefix}-clickhouse-s3"
  policy = data.aws_iam_policy_document.clickhouse_s3.json
  tags   = local.common_tags
}

resource "aws_iam_role_policy_attachment" "clickhouse_s3" {
  role       = aws_iam_role.clickhouse.name
  policy_arn = aws_iam_policy.clickhouse_s3.arn
}
