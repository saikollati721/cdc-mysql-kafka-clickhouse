# IAM role assumed by the Kafka Connect pod via IRSA.
# Permits:
#   - MSK SASL/IAM auth (connect, read, write, manage offsets, manage groups)
#   - SecretsManager:GetSecretValue on the two secrets created in secrets.tf

data "aws_iam_policy_document" "connect_assume" {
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
      values   = ["system:serviceaccount:${var.k8s_namespace}:${var.k8s_service_account}"]
    }
  }
}

resource "aws_iam_role" "connect" {
  name               = "${local.name_prefix}-connect"
  assume_role_policy = data.aws_iam_policy_document.connect_assume.json
  tags               = local.common_tags
}

data "aws_iam_policy_document" "connect_msk" {
  statement {
    sid    = "MSKConnect"
    effect = "Allow"
    actions = [
      "kafka-cluster:Connect",
      "kafka-cluster:AlterCluster",
      "kafka-cluster:DescribeCluster",
    ]
    resources = [aws_msk_cluster.this.arn]
  }

  statement {
    sid    = "MSKTopics"
    effect = "Allow"
    actions = [
      "kafka-cluster:DescribeTopic",
      "kafka-cluster:CreateTopic",
      "kafka-cluster:WriteData",
      "kafka-cluster:ReadData",
      "kafka-cluster:AlterTopic",
    ]
    # All topics under the cluster — Debezium and the sink create their own,
    # plus internal connect.* topics for config/offset/status storage.
    resources = ["arn:${local.partition}:kafka:${var.region}:${local.account_id}:topic/${aws_msk_cluster.this.cluster_name}/*"]
  }

  statement {
    sid    = "MSKGroups"
    effect = "Allow"
    actions = [
      "kafka-cluster:AlterGroup",
      "kafka-cluster:DescribeGroup",
    ]
    resources = ["arn:${local.partition}:kafka:${var.region}:${local.account_id}:group/${aws_msk_cluster.this.cluster_name}/*"]
  }

  statement {
    sid    = "SecretsRead"
    effect = "Allow"
    actions = [
      "secretsmanager:GetSecretValue",
      "secretsmanager:DescribeSecret",
    ]
    resources = [
      aws_secretsmanager_secret.mysql.arn,
      aws_secretsmanager_secret.clickhouse.arn,
    ]
  }
}

resource "aws_iam_policy" "connect" {
  name   = "${local.name_prefix}-connect"
  policy = data.aws_iam_policy_document.connect_msk.json
  tags   = local.common_tags
}

resource "aws_iam_role_policy_attachment" "connect" {
  role       = aws_iam_role.connect.name
  policy_arn = aws_iam_policy.connect.arn
}
