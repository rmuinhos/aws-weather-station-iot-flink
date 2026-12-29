# Passo 4: Kinesis raw -> Lambda -> DynamoDB (ultimo estado de cada estacao).
#
# Kinesis [raw] --(event source mapping: polling, lotes por shard)--> Lambda estado-atual --> DynamoDB

locals {
  estado_atual_name = "${local.name_prefix}-estado-atual-${var.env}"
}

# ---------- Tabela ----------

# Uma linha por estacao (chave = nome do thing). On-demand: sem capacidade para planejar
# e custo por requisicao (~12 gravacoes/min aqui). Criptografia em repouso e padrao.
resource "aws_dynamodb_table" "estado_atual" {
  name         = local.estado_atual_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "device"

  attribute {
    name = "device"
    type = "S"
  }
}

# ---------- Codigo ----------

# O provider archive empacota a pasta em zip; o hash muda quando o codigo muda,
# e o Terraform republica a funcao.
data "archive_file" "estado_atual" {
  type        = "zip"
  source_dir  = "${path.module}/../lambdas/estado_atual"
  output_path = "${path.module}/.build/estado_atual.zip"
  excludes    = ["__pycache__"]
}

# ---------- Papel da Lambda ----------

data "aws_iam_policy_document" "lambda_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "estado_atual" {
  name                 = "${local.estado_atual_name}${local.iam_role_suffix}"
  assume_role_policy   = data.aws_iam_policy_document.lambda_trust.json
  permissions_boundary = local.iam_permissions_boundary
}

data "aws_iam_policy_document" "estado_atual" {
  # O event source mapping usa o papel DA FUNCAO para ler o stream.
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
  statement {
    sid       = "ListStreams"
    actions   = ["kinesis:ListStreams"]
    resources = ["*"] # ListStreams nao aceita recurso especifico
  }
  statement {
    sid       = "WriteState"
    actions   = ["dynamodb:PutItem"]
    resources = [aws_dynamodb_table.estado_atual.arn]
  }
  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.estado_atual.arn}:*"]
  }
}

resource "aws_iam_role_policy" "estado_atual" {
  name   = "kinesis-dynamodb-logs"
  role   = aws_iam_role.estado_atual.id
  policy = data.aws_iam_policy_document.estado_atual.json
}

# Criado pelo Terraform (e nao pela Lambda no 1o log) para controlar a retencao.
resource "aws_cloudwatch_log_group" "estado_atual" {
  name              = "/aws/lambda/${local.estado_atual_name}"
  retention_in_days = 7
}

# ---------- Funcao ----------

resource "aws_lambda_function" "estado_atual" {
  function_name    = local.estado_atual_name
  role             = aws_iam_role.estado_atual.arn
  runtime          = "python3.13"
  architectures    = ["arm64"] # Graviton: ~20% mais barato por GB-s
  handler          = "handler.handler"
  filename         = data.archive_file.estado_atual.output_path
  source_code_hash = data.archive_file.estado_atual.output_base64sha256
  memory_size      = 128
  timeout          = 30

  environment {
    variables = {
      TABLE_NAME = aws_dynamodb_table.estado_atual.name
    }
  }

  depends_on = [aws_iam_role_policy.estado_atual, aws_cloudwatch_log_group.estado_atual]
}

# ---------- Ligacao Kinesis -> Lambda ----------

# O event source mapping e um consumidor do stream gerenciado pela Lambda: faz GetRecords
# em cada shard e chama a funcao com lotes. Um lote por shard por vez: a ordem por shard
# e preservada, e o paralelismo e o numero de shards (ajustavel com parallelization_factor).
resource "aws_lambda_event_source_mapping" "estado_atual" {
  event_source_arn  = aws_kinesis_stream.raw.arn
  function_name     = aws_lambda_function.estado_atual.arn
  starting_position = "LATEST" # so o que chegar depois da criacao; TRIM_HORIZON leria as 24 h retidas

  batch_size                         = 100
  maximum_batching_window_in_seconds = 0 # chama assim que houver registro (estado "ao vivo")

  # Tratamento de erro. Sem isso, um registro que sempre falha trava o shard por 24 h.
  function_response_types        = ["ReportBatchItemFailures"] # a funcao diz qual registro falhou
  bisect_batch_on_function_error = true                        # se a funcao quebrar, divide o lote
  maximum_retry_attempts         = 3
  maximum_record_age_in_seconds  = 3600 # descarta registros com mais de 1 h sem sucesso
}
