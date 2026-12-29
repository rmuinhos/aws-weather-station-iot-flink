# Passo 6 (Fase 4): aplicacao Managed Service for Apache Flink (PyFlink, Flink 1.20).
#
# CUSTO: ~US$ 0,23/h enquanto RUNNING (1 KPU do job + 1 KPU de orquestracao por aplicacao,
# US$ 0,11/KPU-h, + armazenamento). Parada (READY) nao cobra KPU.
# var.flink_session liga/desliga: o padrao e false, entao um "terraform apply" sem a variavel PARA o job.
#
#   terraform apply -var flink_session=true    # inicia a sessao
#   terraform apply                            # encerra (para a aplicacao)

locals {
  flink_app_name   = "${local.name_prefix}-flink-${var.env}"
  flink_jar        = "flink-sql-connector-aws-kinesis-streams-5.1.0-1.20.jar"
  agregados_prefix = "agregados/5min/"
  flink_code_key   = "artifacts/flink/estacao_job-${data.archive_file.flink_job.output_md5}.zip"
}

# ---------- Codigo ----------

# Zip com main.py + lib/<conector>.jar (rode scripts/fetch-flink-deps.ps1 antes).
data "archive_file" "flink_job" {
  type        = "zip"
  source_dir  = "${path.module}/../flink/estacao_job"
  output_path = "${path.module}/.build/estacao_job.zip"
  excludes    = ["__pycache__"]
}

# O nome do objeto leva o hash do zip: codigo novo = chave nova = o Terraform atualiza a aplicacao.
resource "aws_s3_object" "flink_job" {
  bucket = aws_s3_bucket.datalake.id
  key    = local.flink_code_key
  source = data.archive_file.flink_job.output_path
}

# ---------- Papel da aplicacao ----------

data "aws_iam_policy_document" "flink_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kinesisanalytics.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "flink" {
  name                 = "${local.flink_app_name}${local.iam_role_suffix}"
  assume_role_policy   = data.aws_iam_policy_document.flink_trust.json
  permissions_boundary = local.iam_permissions_boundary
}

data "aws_iam_policy_document" "flink" {
  statement {
    sid       = "ReadCode"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.datalake.arn}/artifacts/flink/*"]
  }
  statement {
    sid = "ReadRawStream"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:GetRecords",
      "kinesis:GetShardIterator",
      "kinesis:ListShards",
    ]
    resources = [aws_kinesis_stream.raw.arn]
  }
  # O filesystem sink grava partes, lista e remove temporarios ao confirmar no checkpoint.
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.datalake.arn]
  }
  statement {
    sid = "WriteAggregates"
    actions = [
      "s3:AbortMultipartUpload",
      "s3:DeleteObject",
      "s3:GetObject",
      "s3:ListMultipartUploadParts",
      "s3:PutObject",
    ]
    resources = ["${aws_s3_bucket.datalake.arn}/${local.agregados_prefix}*"]
  }
  statement {
    sid = "WriteAlerts"
    actions = [
      "kinesis:DescribeStream",
      "kinesis:DescribeStreamSummary",
      "kinesis:ListShards",
      "kinesis:PutRecord",
      "kinesis:PutRecords",
    ]
    resources = [local.alertas_stream_arn]
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:DescribeLogGroups", "logs:DescribeLogStreams", "logs:PutLogEvents"]
    resources = [aws_cloudwatch_log_group.flink.arn, "${aws_cloudwatch_log_group.flink.arn}:*"]
  }
  statement {
    sid       = "Metrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"] # PutMetricData nao aceita recurso especifico
  }
}

resource "aws_iam_role_policy" "flink" {
  name   = "kinesis-s3-logs-metrics"
  role   = aws_iam_role.flink.id
  policy = data.aws_iam_policy_document.flink.json
}

# ---------- Logs ----------

resource "aws_cloudwatch_log_group" "flink" {
  name              = "/aws/kinesis-analytics/${local.flink_app_name}"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_stream" "flink" {
  name           = "application"
  log_group_name = aws_cloudwatch_log_group.flink.name
}

# ---------- Aplicacao ----------

resource "aws_kinesisanalyticsv2_application" "flink" {
  name                   = local.flink_app_name
  runtime_environment    = "FLINK-1_20"
  service_execution_role = aws_iam_role.flink.arn
  start_application      = var.flink_session

  application_configuration {
    application_code_configuration {
      code_content_type = "ZIPFILE"
      code_content {
        s3_content_location {
          bucket_arn = aws_s3_bucket.datalake.arn
          file_key   = aws_s3_object.flink_job.key
        }
      }
    }

    environment_properties {
      # Grupo reservado: diz ao Managed Flink que e uma aplicacao Python e qual jar carregar.
      property_group {
        property_group_id = "kinesis.analytics.flink.run.options"
        property_map = {
          python  = "main.py"
          jarfile = "lib/${local.flink_jar}"
        }
      }
      # Configuracao do job, lida pelo main.py.
      property_group {
        property_group_id = "estacao"
        # O servico rejeita valor vazio: source_init_timestamp so entra com AT_TIMESTAMP.
        property_map = merge({
          raw_stream_arn    = aws_kinesis_stream.raw.arn
          aws_region        = var.region
          agregados_path    = "s3://${aws_s3_bucket.datalake.bucket}/${local.agregados_prefix}"
          watermark_seconds = tostring(var.flink_watermark_seconds)
          # Passo 7a: alertas
          alertas_stream_arn      = local.alertas_stream_arn
          pressure_window_minutes = tostring(var.pressure_window_minutes)
          pressure_drop_hpa       = tostring(var.pressure_drop_hpa)
          temp_diff_c             = tostring(var.temp_diff_c)
          temp_diff_min_count     = tostring(var.temp_diff_min_count)
          # Passo 7b: estacao silenciosa
          silence_minutes = tostring(var.silence_minutes)
          # Passo 8: leitura da fonte e reprocessamento
          empty_fetch_interval = var.flink_empty_fetch_interval
          source_init_position = var.flink_start_position
        }, var.flink_start_timestamp == "" ? {} : { source_init_timestamp = var.flink_start_timestamp })
      }
    }

    flink_application_configuration {
      # DEFAULT: checkpoint a cada 60 s, exatamente-uma-vez. O filesystem sink depende disso.
      checkpoint_configuration {
        configuration_type = "DEFAULT"
      }
      monitoring_configuration {
        configuration_type = "CUSTOM"
        log_level          = "INFO"
        metrics_level      = "APPLICATION"
      }
      # 1 subtarefa, 1 KPU, sem autoscaling: o minimo possivel (e mais que suficiente).
      parallelism_configuration {
        configuration_type   = "CUSTOM"
        parallelism          = 1
        parallelism_per_kpu  = 1
        auto_scaling_enabled = false
      }
    }

    # Sem snapshots por enquanto: cada inicio comeca do zero (LATEST). Snapshots entram no Passo 8.
    application_snapshot_configuration {
      snapshots_enabled = false
    }
  }

  cloudwatch_logging_options {
    log_stream_arn = aws_cloudwatch_log_stream.flink.arn
  }

  # Na sessao, o stream de alertas precisa existir antes do job iniciar; ao encerrar,
  # o Terraform para a aplicacao antes de destruir o stream.
  depends_on = [aws_iam_role_policy.flink, aws_kinesis_stream.alertas]
}

# ---------- Tabela dos agregados no Glue (consulta no Athena) ----------

resource "aws_glue_catalog_table" "agregados_5min" {
  name          = "agregados_5min"
  database_name = aws_glue_catalog_database.lab.name
  description   = "Agregados de 5 min por estacao, gerados pelo Flink (janela tumbling em tempo de evento)."
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                      = "TRUE"
    classification                = "json"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "2026-01-01,NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "storage.location.template"   = "s3://${aws_s3_bucket.datalake.bucket}/${local.agregados_prefix}dt=$${dt}/"
  }

  partition_keys {
    name = "dt"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.datalake.bucket}/${local.agregados_prefix}"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }

    # Lista (e nao mapa) para manter a ordem das colunas igual a do job.
    dynamic "columns" {
      for_each = [
        ["device", "string"], ["window_start", "timestamp"], ["window_end", "timestamp"],
        ["n", "bigint"], ["duplicatas", "bigint"], ["perdas", "bigint"], ["seq_min", "bigint"], ["seq_max", "bigint"], ["suspeitas", "bigint"],
        ["p_media", "double"], ["p_min", "double"], ["p_max", "double"],
        ["tb_media", "double"], ["td_media", "double"], ["u_media", "double"],
      ]
      content {
        name = columns.value[0]
        type = columns.value[1]
      }
    }
  }
}
