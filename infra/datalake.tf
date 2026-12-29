# Passo 5 (Fase 3): data lake em S3 + Glue Data Catalog + Athena.
#
# Layout do bucket:
#   telemetria/raw/dt=YYYY-MM-DD/...parquet   dados (particao = data do EVENTO, campo ts, UTC)
#   errors/telemetria-raw/...                 registros que o Firehose nao conseguiu particionar/converter
#   athena-results/                           resultados das consultas do Athena

locals {
  datalake_bucket = "${local.name_prefix}-datalake-${var.env}-${local.account_id}" # nome de bucket e global
  raw_prefix      = "telemetria/raw/"
  glue_database   = "${local.name_prefix}_${var.env}" # Glue/Athena: sem "-"
}

# ---------- Bucket ----------

resource "aws_s3_bucket" "datalake" {
  bucket = local.datalake_bucket
}

resource "aws_s3_bucket_public_access_block" "datalake" {
  bucket                  = aws_s3_bucket.datalake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# SSE-S3 (AES256): criptografia em repouso sem custo de KMS por requisicao.
resource "aws_s3_bucket_server_side_encryption_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Nega qualquer acesso sem TLS.
data "aws_iam_policy_document" "datalake_bucket" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    resources = [aws_s3_bucket.datalake.arn, "${aws_s3_bucket.datalake.arn}/*"]
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  policy = data.aws_iam_policy_document.datalake_bucket.json
}

resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  rule {
    id     = "expire-athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
  }

  rule {
    id     = "expire-delivery-errors"
    status = "Enabled"
    filter {
      prefix = "errors/"
    }
    expiration {
      days = 30
    }
  }
}

# ---------- Catalogo ----------

resource "aws_glue_catalog_database" "lab" {
  name        = local.glue_database
  description = "Estacao IoT: data lake do laboratorio."
}

# Tabela Hive sobre Parquet. Ela tem dois papeis:
# 1. O Firehose le estas colunas para converter JSON -> Parquet.
# 2. O Athena consulta por ela.
# Partition projection: o Athena calcula as particoes (dt) a partir das propriedades abaixo,
# sem crawler, sem MSCK REPAIR e sem ALTER TABLE ADD PARTITION.
resource "aws_glue_catalog_table" "telemetria_raw" {
  name          = "telemetria_raw"
  database_name = aws_glue_catalog_database.lab.name
  description   = "Telemetria bruta das estacoes (1 linha por mensagem), particionada pela data do evento (ts, UTC)."
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL       = "TRUE"
    classification = "parquet"

    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "2026-01-01,NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
    "storage.location.template"   = "s3://${aws_s3_bucket.datalake.bucket}/${local.raw_prefix}dt=$${dt}/"
  }

  partition_keys {
    name    = "dt"
    type    = "string"
    comment = "Data do evento (ts do ESP32), UTC, yyyy-MM-dd"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.datalake.bucket}/${local.raw_prefix}"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    # Contrato de dados (PROJECT_CONTEXT, secao 6) + ingest_ts da regra IoT.
    columns {
      name    = "device"
      type    = "string"
      comment = "Nome do thing"
    }
    columns {
      name    = "ts"
      type    = "bigint"
      comment = "Tempo do evento: epoch em segundos (relogio do ESP32 via NTP)"
    }
    columns {
      name    = "seq"
      type    = "bigint"
      comment = "Contador do dispositivo (perdas, duplicatas, desordem)"
    }
    columns {
      name    = "pressure_hpa"
      type    = "double"
      comment = "BMP180"
    }
    columns {
      name    = "temp_bmp"
      type    = "double"
      comment = "BMP180, graus C"
    }
    columns {
      name    = "temp_dht"
      type    = "double"
      comment = "DHT11, graus C"
    }
    columns {
      name    = "humidity"
      type    = "double"
      comment = "DHT11, %"
    }
    columns {
      name    = "ingest_ts"
      type    = "bigint"
      comment = "Chegada no IoT Core: epoch em milissegundos"
    }
  }
}

# ---------- Athena ----------

# Workgroup com resultado no bucket do projeto e limite de bytes lidos por consulta
# (guardrail de custo: o Athena cobra US$ 5 por TB lido).
resource "aws_athena_workgroup" "lab" {
  name          = "${local.name_prefix}-${var.env}"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 1073741824 # 1 GB

    result_configuration {
      output_location = "s3://${aws_s3_bucket.datalake.bucket}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
