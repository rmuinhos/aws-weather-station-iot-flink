# Passo 3: regra IoT que copia cada mensagem de telemetria para o Kinesis.
#
# Fluxo: estacao/<thing>/telemetria --(SQL da regra)--> Kinesis [estacao-telemetria-raw-lab]
#        falha ao gravar no Kinesis  --(error_action)--> CloudWatch Logs

locals {
  # Nome de regra IoT aceita so letras, numeros e "_" (sem "-").
  iot_rule_name = "${local.name_prefix}_telemetria_raw_${var.env}"
}

# ---------- Papel que o IoT Core assume para executar as acoes da regra ----------

data "aws_iam_policy_document" "iot_rule_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["iot.amazonaws.com"]
    }
    # Evita "confused deputy": so esta regra, nesta conta, assume o papel.
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
    condition {
      test     = "ArnLike"
      variable = "aws:SourceArn"
      values   = ["arn:aws:iot:${var.region}:${local.account_id}:rule/${local.iot_rule_name}"]
    }
  }
}

resource "aws_iam_role" "iot_rule" {
  name                 = "${local.name_prefix}-iot-rule-${var.env}${local.iam_role_suffix}"
  assume_role_policy   = data.aws_iam_policy_document.iot_rule_trust.json
  permissions_boundary = local.iam_permissions_boundary
}

# Politica inline (sem politica gerenciada propria). Menor privilegio: so este stream e este log group.
data "aws_iam_policy_document" "iot_rule" {
  statement {
    sid       = "PutTelemetry"
    actions   = ["kinesis:PutRecord"]
    resources = [aws_kinesis_stream.raw.arn]
  }
  statement {
    sid       = "WriteRuleErrors"
    actions   = ["logs:CreateLogStream", "logs:DescribeLogStreams", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.iot_rule_errors.arn}:*"]
  }
}

resource "aws_iam_role_policy" "iot_rule" {
  name   = "kinesis-and-error-logs"
  role   = aws_iam_role.iot_rule.id
  policy = data.aws_iam_policy_document.iot_rule.json
}

# ---------- Destino dos erros da regra ----------

resource "aws_cloudwatch_log_group" "iot_rule_errors" {
  name              = "/aws/iot/${local.iot_rule_name}/errors"
  retention_in_days = 7
}

# ---------- A regra ----------

resource "aws_iot_topic_rule" "telemetria_raw" {
  name        = local.iot_rule_name
  description = "Telemetria das estacoes para o Kinesis raw, com ingest_ts."
  enabled     = true

  # timestamp() = hora de chegada no IoT Core, em epoch MILISSEGUNDOS (ts do device esta em segundos).
  # ingest_ts - ts*1000 = latencia device -> IoT Core (inclui erro do relogio NTP do ESP32).
  sql         = "SELECT *, timestamp() AS ingest_ts FROM 'estacao/+/telemetria'"
  sql_version = "2016-03-23"

  kinesis {
    stream_name = aws_kinesis_stream.raw.name
    role_arn    = aws_iam_role.iot_rule.arn
    # topic(2) = segundo nivel do topico = nome do thing. Vem do topico, que a politica IoT
    # amarra ao certificado, e nao do campo "device" do payload, que o firmware poderia errar.
    # Mesmo dispositivo -> mesmo shard -> ordem preservada por estacao.
    partition_key = "$${topic(2)}"
  }

  error_action {
    cloudwatch_logs {
      log_group_name = aws_cloudwatch_log_group.iot_rule_errors.name
      role_arn       = aws_iam_role.iot_rule.arn
    }
  }

  # O IoT Core valida o papel ao criar a regra; a politica inline precisa existir antes.
  depends_on = [aws_iam_role_policy.iot_rule]
}
