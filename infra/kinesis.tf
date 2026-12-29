# Passo 3: stream bruto da telemetria.
#
# Modo PROVISIONED com 1 shard (decisao da Fase 2): ~US$ 0,015/h contra ~US$ 0,04/h do on-demand.
# Um shard aceita 1 MB/s ou 1.000 registros/s de escrita e entrega 2 MB/s de leitura,
# muito acima de duas estacoes publicando a cada 10 s.
resource "aws_kinesis_stream" "raw" {
  name             = "${local.name_prefix}-telemetria-raw-${var.env}"
  shard_count      = var.raw_shard_count
  retention_period = 24 # horas; acima disso a retencao estendida e cobrada por shard-hora

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }

  # Criptografia em repouso com a chave gerenciada pela AWS (sem custo de KMS por chave).
  # Produtores e consumidores com permissao no stream usam a chave sem politica extra.
  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis"
}
