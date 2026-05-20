resource "aws_security_group" "msk" {
  name        = "${local.name_prefix}-msk"
  description = "Inbound to MSK brokers from EKS workers."
  vpc_id      = var.vpc_id
  tags        = local.common_tags
}

resource "aws_security_group_rule" "msk_ingress_iam" {
  for_each                 = toset(var.client_security_group_ids)
  type                     = "ingress"
  from_port                = 9098
  to_port                  = 9098
  protocol                 = "tcp"
  source_security_group_id = each.value
  security_group_id        = aws_security_group.msk.id
  description              = "SASL_SSL with IAM auth"
}

resource "aws_security_group_rule" "msk_ingress_tls" {
  for_each                 = toset(var.client_security_group_ids)
  type                     = "ingress"
  from_port                = 9094
  to_port                  = 9094
  protocol                 = "tcp"
  source_security_group_id = each.value
  security_group_id        = aws_security_group.msk.id
  description              = "TLS for tooling (kafka-console-*) — optional"
}

resource "aws_security_group_rule" "msk_egress_all" {
  type              = "egress"
  from_port         = 0
  to_port           = 0
  protocol          = "-1"
  cidr_blocks       = ["0.0.0.0/0"]
  security_group_id = aws_security_group.msk.id
}

resource "aws_kms_key" "msk" {
  description             = "Encrypts MSK data at rest for ${local.name_prefix}."
  deletion_window_in_days = 7
  enable_key_rotation     = true
  tags                    = local.common_tags
}

resource "aws_cloudwatch_log_group" "msk_broker" {
  name              = "/aws/msk/${local.name_prefix}/broker"
  retention_in_days = 14
  tags              = local.common_tags
}

resource "aws_msk_cluster" "this" {
  cluster_name           = local.name_prefix
  kafka_version          = var.kafka_version
  number_of_broker_nodes = var.broker_count

  broker_node_group_info {
    instance_type   = var.broker_instance_type
    client_subnets  = var.private_subnet_ids
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info {
        volume_size = var.broker_ebs_volume_gb
      }
    }
  }

  client_authentication {
    sasl {
      iam = true
    }
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = aws_kms_key.msk.arn
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  enhanced_monitoring = "PER_TOPIC_PER_BROKER"

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk_broker.name
      }
    }
  }

  tags = local.common_tags

  lifecycle {
    ignore_changes = [
      # MSK adds a default config revision automatically; ignore drift on that.
      configuration_info,
    ]
  }
}
