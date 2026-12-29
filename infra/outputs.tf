output "account_id" {
  description = "Conta onde o Terraform aplicou."
  value       = data.aws_caller_identity.current.account_id
}

output "iot_endpoint" {
  description = "Endpoint MQTT (ATS) do IoT Core: MQTT_HOST no secrets.h."
  value       = data.aws_iot_endpoint.data_ats.endpoint_address
}

output "device_certificate_pem" {
  description = "Certificado assinado de cada dispositivo (publico; a chave fica em certs/<nome>/device.key)."
  value       = { for k, c in aws_iot_certificate.device : k => c.certificate_pem }
  # O provider marca certificate_pem como sensivel. Leitura: terraform output -json device_certificate_pem
  sensitive = true
}

output "raw_stream_name" {
  description = "Stream Kinesis com a telemetria bruta."
  value       = aws_kinesis_stream.raw.name
}

output "iot_rule_name" {
  description = "Regra IoT que grava no stream raw."
  value       = aws_iot_topic_rule.telemetria_raw.name
}

output "estado_atual_table" {
  description = "Tabela DynamoDB com o ultimo estado de cada estacao."
  value       = aws_dynamodb_table.estado_atual.name
}

output "estado_atual_function" {
  description = "Lambda que grava o estado atual."
  value       = aws_lambda_function.estado_atual.function_name
}

output "datalake_bucket" {
  description = "Bucket do data lake."
  value       = aws_s3_bucket.datalake.bucket
}

output "athena_workgroup" {
  description = "Workgroup do Athena (use este, nao o primary)."
  value       = aws_athena_workgroup.lab.name
}

output "glue_database" {
  description = "Banco do Glue Data Catalog."
  value       = aws_glue_catalog_database.lab.name
}

output "budget_name" {
  description = "Nome do orcamento do projeto."
  value       = aws_budgets_budget.project.name
}

output "flink_application" {
  description = "Aplicacao Managed Flink."
  value       = aws_kinesisanalyticsv2_application.flink.name
}

output "flink_session" {
  description = "Sessao de streaming ligada? (Flink rodando e cobrando)"
  value       = var.flink_session
}

output "alertas_topic" {
  description = "Topico SNS dos alertas (confirme a assinatura no e-mail)."
  value       = aws_sns_topic.alertas.arn
}
