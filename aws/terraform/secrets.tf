# Credentials live in Secrets Manager and are projected into the Connect pod
# via the External Secrets Operator (see aws/k8s/30-connect-config.yaml).

locals {
  mysql_host = split(":", var.mysql_endpoint)[0]
  mysql_port = length(split(":", var.mysql_endpoint)) > 1 ? split(":", var.mysql_endpoint)[1] : "3306"
}

resource "aws_secretsmanager_secret" "mysql" {
  name        = "${local.name_prefix}/mysql/debezium"
  description = "Credentials for the Debezium replication user on the source MySQL."
  tags        = local.common_tags
}

resource "aws_secretsmanager_secret_version" "mysql" {
  secret_id = aws_secretsmanager_secret.mysql.id
  secret_string = jsonencode({
    username = var.mysql_debezium_username
    password = var.mysql_debezium_password
    host     = local.mysql_host
    port     = local.mysql_port
  })
}

resource "aws_secretsmanager_secret" "clickhouse" {
  name        = "${local.name_prefix}/clickhouse/cdc"
  description = "Credentials for the ClickHouse user the sink connector writes as."
  tags        = local.common_tags
}

resource "aws_secretsmanager_secret_version" "clickhouse" {
  secret_id = aws_secretsmanager_secret.clickhouse.id
  secret_string = jsonencode({
    username = var.clickhouse_username
    password = var.clickhouse_password
    host     = var.clickhouse_endpoint
    port     = "8123"
  })
}
