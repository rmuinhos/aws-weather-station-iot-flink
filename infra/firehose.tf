# Passo 5 (Fase 3): Kinesis raw -> Firehose -> S3 (Parquet, particionado pela data do evento).
#
# Kinesis raw --(Firehose le como consumidor)--> JQ extrai dt do ts --> buffer --> JSON->Parquet --> S3 dt=.../

locals {
  firehose_name = "${local.name_prefix}-telemetria-raw-s3-${var.env}"
}

# ---------- Papel do Firehose ----------

data "aws_iam_policy_document" "firehose_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["firehose.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "firehose" {
  name                 = "${local.firehose_name}${local.iam_role_suffix}"
  assume_role_policy   = data.aws_iam_policy_document.firehose_trust.json
  permissions_boundary = local.iam_permissions_boundary
}

data "aws_iam_policy_document" "firehose" {
  # Fonte: o Firehose e um consumidor do stream, como a Lambda.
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
  # Destino: so este bucket.
  statement {
    sid = "WriteDatalake"
    actions = [
      "s3:AbortMultipartUpload",
      "s3:GetBucketLocation",
      "s3:GetObject",
      "s3:ListBucket",
      "s3:ListBucketMultipartUploads",
      "s3:PutObject",
    ]
    resources = [aws_s3_bucket.datalake.arn, "${aws_s3_bucket.datalake.arn}/*"]
  }
  # Conversao para Parquet: le o schema da tabela no Glue.
  statement {
    sid     = "ReadSchema"
    actions = ["glue:GetTable", "glue:GetTableVersion", "glue:GetTableVersions"]
    resources = [
      "arn:aws:glue:${var.region}:${local.account_id}:catalog",
      "arn:aws:glue:${var.region}:${local.account_id}:database/${aws_glue_catalog_database.lab.name}",
      "arn:aws:glue:${var.region}:${local.account_id}:table/${aws_glue_catalog_database.lab.name}/${aws_glue_catalog_table.telemetria_raw.name}",
    ]
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.firehose.arn}:*"]
  }
}

resource "aws_iam_role_policy" "firehose" {
  name   = "kinesis-s3-glue-logs"
  role   = aws_iam_role.firehose.id
  policy = data.aws_iam_policy_document.firehose.json
}

# ---------- Logs de entrega ----------

resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/kinesisfirehose/${local.firehose_name}"
  retention_in_days = 7
}

resource "aws_cloudwatch_log_stream" "firehose" {
  name           = "DestinationDelivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

# ---------- Firehose ----------

resource "aws_kinesis_firehose_delivery_stream" "telemetria_raw" {
  name        = local.firehose_name
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.raw.arn
    role_arn           = aws_iam_role.firehose.arn
  }

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose.arn
    bucket_arn = aws_s3_bucket.datalake.arn

    # Particionamento dinamico: a chave dt vem do CONTEUDO do registro (tempo do evento),
    # nao da hora de chegada. Um registro atrasado cai na particao do dia em que foi medido.
    prefix              = "${local.raw_prefix}dt=!{partitionKeyFromQuery:dt}/"
    error_output_prefix = "errors/telemetria-raw/!{firehose:error-output-type}/dt=!{timestamp:yyyy-MM-dd}/"

    # Buffer: grava quando atingir 64 MB OU 300 s, o que vier primeiro (por particao).
    # Neste volume e sempre o tempo: ~1 arquivo a cada 5 min. 64 MB e o minimo com conversao de formato.
    buffering_size     = 64
    buffering_interval = var.firehose_buffer_seconds

    dynamic_partitioning_configuration {
      enabled = true
    }

    processing_configuration {
      enabled = true
      processors {
        # JQ sobre cada registro JSON: ts (epoch s) -> "yyyy-MM-dd" em UTC.
        # Registro sem ts valido falha aqui e vai para errors/.
        type = "MetadataExtraction"
        parameters {
          parameter_name  = "MetadataExtractionQuery"
          parameter_value = "{dt: .ts | strftime(\"%Y-%m-%d\")}"
        }
        parameters {
          parameter_name  = "JsonParsingEngine"
          parameter_value = "JQ-1.6"
        }
      }
    }

    data_format_conversion_configuration {
      input_format_configuration {
        deserializer {
          open_x_json_ser_de {}
        }
      }
      output_format_configuration {
        serializer {
          parquet_ser_de {
            compression = "SNAPPY"
          }
        }
      }
      schema_configuration {
        database_name = aws_glue_catalog_database.lab.name
        table_name    = aws_glue_catalog_table.telemetria_raw.name
        role_arn      = aws_iam_role.firehose.arn
        region        = var.region
      }
    }

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.firehose.name
    }
  }

  # O Firehose valida o papel ao criar o stream; a politica precisa existir antes.
  depends_on = [aws_iam_role_policy.firehose]
}
