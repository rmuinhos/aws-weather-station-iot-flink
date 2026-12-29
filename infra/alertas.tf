# Passo 7a (Fase 4): alertas do Flink -> Kinesis alertas -> Lambda (cooldown) -> SNS -> e-mail.
#
# O stream e o consumidor da Lambda so existem durante a sessao (var.flink_session), porque
# o stream cobra por hora mesmo ocioso. SNS, Lambda e tabela de cooldown ficam sempre (sem custo fixo).

locals {
  alertas_name = "${local.name_prefix}-alertas-${var.env}"
  # ARN montado (e nao lido do recurso) para as politicas e o Flink nao dependerem de o stream existir.
  alertas_stream_arn = "arn:aws:kinesis:${var.region}:${local.account_id}:stream/${local.alertas_name}"
}

# ---------- Stream de alertas (so na sessao) ----------

resource "aws_kinesis_stream" "alertas" {
  count            = var.flink_session ? 1 : 0
  name             = local.alertas_name
  shard_count      = 1
  retention_period = 24

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis"
}

# ---------- SNS ----------

resource "aws_sns_topic" "alertas" {
  name              = local.alertas_name
  kms_master_key_id = "alias/aws/sns"
}

# Assinatura por e-mail: fica "PendingConfirmation" ate voce clicar no link do e-mail da AWS.
resource "aws_sns_topic_subscription" "alertas_email" {
  topic_arn = aws_sns_topic.alertas.arn
  protocol  = "email"
  endpoint  = coalesce(var.alert_email, var.budget_email)
}

# ---------- Cooldown ----------

# Uma linha por (estacao, tipo de alerta) com o ultimo envio. TTL apaga a linha vencida.
resource "aws_dynamodb_table" "alertas_cooldown" {
  name         = "${local.alertas_name}-cooldown"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  ttl {
    attribute_name = "expira_em"
    enabled        = true
  }
}

# ---------- Lambda ----------

data "archive_file" "alertas" {
  type        = "zip"
  source_dir  = "${path.module}/../lambdas/alertas"
  output_path = "${path.module}/.build/alertas.zip"
  excludes    = ["__pycache__"]
}

resource "aws_iam_role" "alertas" {
  name                 = "${local.alertas_name}${local.iam_role_suffix}"
  assume_role_policy   = data.aws_iam_policy_document.lambda_trust.json
  permissions_boundary = local.iam_permissions_boundary
}

data "aws_iam_policy_document" "alertas" {
  statement {
    sid = "ReadAlertStream"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards",
    ]
    resources = [local.alertas_stream_arn]
  }
  statement {
    sid       = "ListStreams"
    actions   = ["kinesis:ListStreams"]
    resources = ["*"]
  }
  statement {
    sid       = "Cooldown"
    actions   = ["dynamodb:PutItem", "dynamodb:DeleteItem"]
    resources = [aws_dynamodb_table.alertas_cooldown.arn]
  }
  statement {
    sid       = "Publish"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alertas.arn]
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.alertas.arn}:*"]
  }
}

resource "aws_iam_role_policy" "alertas" {
  name   = "kinesis-dynamodb-sns-logs"
  role   = aws_iam_role.alertas.id
  policy = data.aws_iam_policy_document.alertas.json
}

resource "aws_cloudwatch_log_group" "alertas" {
  name              = "/aws/lambda/${local.alertas_name}"
  retention_in_days = 7
}

resource "aws_lambda_function" "alertas" {
  function_name    = local.alertas_name
  role             = aws_iam_role.alertas.arn
  runtime          = "python3.13"
  architectures    = ["arm64"]
  handler          = "handler.handler"
  filename         = data.archive_file.alertas.output_path
  source_code_hash = data.archive_file.alertas.output_base64sha256
  memory_size      = 128
  timeout          = 30

  environment {
    variables = {
      TABLE_NAME       = aws_dynamodb_table.alertas_cooldown.name
      TOPIC_ARN        = aws_sns_topic.alertas.arn
      COOLDOWN_MINUTES = tostring(var.alert_cooldown_minutes)
    }
  }

  depends_on = [aws_iam_role_policy.alertas, aws_cloudwatch_log_group.alertas]
}

# Consumidor do stream de alertas (so na sessao, junto com o stream).
resource "aws_lambda_event_source_mapping" "alertas" {
  count             = var.flink_session ? 1 : 0
  event_source_arn  = aws_kinesis_stream.alertas[0].arn
  function_name     = aws_lambda_function.alertas.arn
  starting_position = "TRIM_HORIZON" # o stream nasce com a sessao: ler desde o inicio nao perde alerta

  batch_size                         = 10
  maximum_batching_window_in_seconds = 0
  function_response_types            = ["ReportBatchItemFailures"]
  bisect_batch_on_function_error     = true
  maximum_retry_attempts             = 3
  maximum_record_age_in_seconds      = 3600
}
