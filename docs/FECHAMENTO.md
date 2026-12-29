# Fechamento da POC — Estação IoT com stream processing na AWS

Data: 2026-12-29. Região `us-east-1`, uma conta AWS de laboratório. Fases 0 a 4 concluídas; Fase 5 parcial (atraso, desordem e reprocessamento; carga em volume fora do escopo); Fase 6 fora do escopo; Fase 3b (Iceberg) registrada como próxima iteração.

## 1. O que foi construído

```
ESP32 x2 ──MQTT/TLS X.509──> IoT Core ──regra SQL (+ingest_ts)──> Kinesis raw (1 shard, provisioned)
                                                                    ├── Lambda estado-atual ──> DynamoDB (último estado por estação)
                                                                    ├── Firehose ──> S3 Parquet dt=<data do evento> ──> Glue ──> Athena
                                                                    └── Managed Flink (PyFlink, só nas sessões)
                                                                          ├── agregados 5 min ──> S3 JSON ──> Glue ──> Athena
                                                                          └── alertas ──> Kinesis alertas (só nas sessões) ──> Lambda (cooldown) ──> SNS ──> e-mail
```

63 recursos no Terraform. Commits por passo (Passos 1 a 8) no repositório.

## 2. Custo real

### Cost Explorer (tag `Project=estacao-iot`), 27–29/12

| Serviço | US$ |
|---|---|
| Amazon Kinesis (Data Streams) | 0,15 |
| Amazon Kinesis Analytics (Managed Flink) | 0,11 |
| S3, DynamoDB, CloudWatch, Athena, Firehose | < 0,01 |
| **Total apurado** | **0,27** |

O Budget `estacao-budget-lab` mostra o mesmo valor (US$ 0,271). O Cost Explorer atrasa até ~24 h: o dia 29 ainda está quase todo de fora.

### Estimativa do período, pelo histórico de operações do Flink

| Item | Uso | US$ |
|---|---|---|
| Flink em RUNNING | 28/12 19:51–20:22, 29/12 13:33–14:56 e 16:45–18:05 ≈ 3,2 h × US$ 0,23 | ~0,74 |
| Kinesis raw | ~2 dias × US$ 0,36 | ~0,72 |
| Kinesis alertas (só nas sessões) | ~3 h × US$ 0,015 | ~0,05 |
| Demais serviços | | < 0,10 |
| **Total estimado da POC até aqui** | | **~US$ 1,60** |

### Custo de manter o ambiente

| Situação | Custo |
|---|---|
| Pausado como está (Flink READY, resto ligado, estações publicando) | ~US$ 0,37/dia, ~US$ 11/mês (quase tudo o stream raw) |
| Cada sessão de Flink | ~US$ 0,25/h |
| Flink esquecido ligado | ~US$ 5,50/dia, ~US$ 165/mês |
| Fora da tag (IoT Core: ~520 mil mensagens/mês com 2 estações a cada 10 s) | ~US$ 0,70/mês, não aparece no Budget |

Decisões que mais pesaram: Kinesis **provisioned** com 1 shard em vez de on-demand (economia de ~US$ 18/mês por stream); stream de alertas **efêmero**; agregados direto no S3 em vez de um segundo stream; `flink_session=false` como padrão.

## 3. Revisão pelos pilares do Well-Architected

### Segurança
**Atende**
- Um certificado X.509 por estação. A chave privada foi gerada localmente e só o CSR foi ao IoT Core: a chave não passou pela AWS nem pelo `tfstate`.
- Política IoT com variáveis de thing: cada certificado só conecta com o próprio client ID (`iot:Connection.Thing.IsAttached`) e só publica no próprio tópico.
- Papéis IAM por serviço com política inline restrita ao recurso, permissions boundary opcional e confiança com `aws:SourceAccount`/`aws:SourceArn`.
- Criptografia em repouso em todos os armazenamentos (Kinesis e SNS com chave gerenciada pela AWS, S3 SSE-S3, DynamoDB padrão); bucket com bloqueio público e negação de acesso sem TLS.
- Segredos fora do git; histórico verificado antes do push.

**Lacunas e recomendações**
1. **O Flink confia no campo `device` do payload.** A política IoT garante o tópico, não o conteúdo: uma estação poderia publicar `"device":"estacao-02"` no próprio tópico e contaminar os agregados e alertas da outra. A Lambda e o Firehose usam a partition key (`topic(2)`), o Flink não. Correção: na regra IoT, `SELECT *, topic(2) AS device, ...` (sobrescreve o campo) ou fazer o Flink usar a partition key.
2. **Qualquer principal com `kinesis:PutRecord` no stream raw injeta dados** sem passar pelo IoT Core (é o que o simulador faz). Aceitável no lab; em produção, restringir `PutRecord` ao papel da regra IoT.
3. Firmware com chave privada e senha do Wi-Fi em texto no flash do ESP32. Recomendação: *flash encryption* e *secure boot* do ESP32, ou o elemento seguro (ATECC608) para a chave.
4. Sem rotação de certificados nem auditoria (IoT Device Defender, CloudTrail para o lab).
5. Credenciais SSO de 1 h copiadas manualmente para o perfil. Recomendação: perfil com `sso_session` e `aws sso login`, sem chaves de longa duração nem cópia de tokens.
6. Estado do Terraform local e sem criptografia. Não tem chaves privadas, mas tem ARNs e configuração. Para mais de uma pessoa: backend S3 com criptografia e `use_lockfile`.

### Confiabilidade
**Atende**
- Retenção de 24 h no Kinesis permitiu reprocessar com `AT_TIMESTAMP`, com resultado determinístico (Passo 8).
- Consumidores idempotentes: escrita condicional por `(ts, seq)` no estado atual e cooldown condicional nos alertas. A entrega "pelo menos uma vez" do Kinesis não gera estado errado nem e-mail duplicado.
- Event source mappings com `ReportBatchItemFailures`, bisect e limite de retentativas: um registro ruim não trava o shard.
- Firehose com prefixo de erros; Flink com checkpoint a cada 60 s e exatamente-uma-vez no sink de arquivos dentro de uma execução.
- Deduplicação `(device, seq)` exata dentro da janela.

**Lacunas e recomendações**
1. **Sem snapshots do Flink**: cada parada zera janelas, a janela OVER de 3 h e os timers de silêncio. A regra de pressão leva ~2,3 h (80% de 36 janelas de 5 min) para voltar a alertar depois de um reinício.
2. **Reprocessar duplica os agregados** (sink só acrescenta). Destino idempotente: Iceberg com `MERGE` (Fase 3b).
3. **Alertas só existem durante as sessões** (Flink e stream efêmeros). Para monitoramento contínuo, isso não serve: seria preciso Flink sempre ligado ou mover silêncio/queda para algo sem custo fixo (ex.: Lambda agendada sobre o DynamoDB para silêncio).
4. Leituras atrasadas demais são descartadas sem rastro (aparecem só como `perdas`). Recomendação: side output de atrasados ou `allowed lateness`.
5. O firmware descarta leituras enquanto está offline (sem buffer local). Recomendação: fila no flash com reenvio, já compatível com o tempo de evento e o `seq`.
6. Event source mappings sem destino on-failure: registro esgotado após 1 h é perdido.
7. Shard único: sem redundância de capacidade; 1.000 registros/s de escrita por shard.

### Excelência operacional
**Atende**
- Tudo em Terraform, com `plan -out` revisado antes de cada `apply`; tags via `default_tags`.
- README com runbook por passo (comandos, verificação, "o que foi criado e por quê").
- Scripts de operação: leitura do Kinesis, consultas no Athena, simulador, custo.
- `flink_session` com padrão seguro: esquecer a variável desliga.

**Lacunas e recomendações**
1. **Sem alarmes nem dashboard** (Fase 6 fora do escopo). Mínimo recomendado: alarmes de `IteratorAge` das Lambdas, erros das Lambdas, `ReadProvisionedThroughputExceeded`, Flink `downtime`/`numRestarts` e estado RUNNING por mais de N horas (contra o esquecimento).
2. **Drift ao parar pelo console**: o Terraform não percebe e não reinicia. Regra: encerrar sempre com `terraform apply`. Na sessão do Passo 8, a expiração da credencial no meio do apply deixou o Flink rodando ~30 min a mais sem que o Terraform acusasse (o plano seguinte deu "No changes" com a aplicação RUNNING); foi preciso parar pela CLI.
3. Erros de SQL só aparecem ao iniciar o job na AWS (~5 min por tentativa). Ex.: `INTERVAL '180' MINUTE` passou com 15 min e quebrou com 180. Recomendação: teste local do PyFlink (Python 3.11 + JDK 11) ou ao menos executar o planner com os valores de produção.
4. Sem CI (fmt/validate/testes das Lambdas a cada commit).

### Eficiência de performance
**Medido**
| Trecho | Latência |
|---|---|
| ESP32 → IoT Core (`ingest_ts - ts`) | ~500–730 ms, quase todo viés do `ts` sem milissegundos |
| IoT Core → Kinesis | ~50 ms |
| Kinesis → DynamoDB (Lambda) | 0,4–1 s; Lambda ~54 ms, 92 MB de 128 MB |
| Kinesis → S3 raw (Firehose) | ~5 min (buffer) |
| Evento → agregado no S3 (Flink) | 5,5–7 min (janela + watermark de 30 s + checkpoint) |

**Lacunas e recomendações**
1. O conector Kinesis 5.0.0 consumia quase todo o limite de leitura do shard; o 5.1.0 com pausa de 2 s levou o throttling de ~2.700/10 min a 0. Para mais consumidores: EFO.
2. Duas leituras da fonte no job (ramo SQL e ramo DataStream). Unificar a fonte economiza leitura e um operador.
3. A regra de silêncio roda em Python ao lado da JVM, com serialização entre os dois processos. Em Java, seria nativa.
4. Arquivos pequenos: ~288 arquivos de ~2 KB por dia no raw. Compactação ou Iceberg.

### Otimização de custos
**Atende**
- Custo fixo reduzido a um stream de 1 shard; Flink e stream de alertas só nas sessões; DynamoDB e Firehose por uso; Lambda arm64 com 128 MB.
- Budget com filtro pela tag `Project`, alertas de 50/80/100% e de previsão; workgroup do Athena com corte de 1 GB por consulta; partition projection e Parquet reduzem bytes lidos.

**Lacunas e recomendações**
1. O Budget avisa com até ~24 h de atraso e não bloqueia. Um Flink esquecido custa ~US$ 5,50/dia antes do primeiro aviso fazer efeito. Recomendação: alarme do CloudWatch sobre o estado RUNNING do Flink (ou uma Lambda agendada que para a aplicação fora do horário).
2. Custo do IoT Core não aparece no Budget (não atribuível por tag).
3. Com o pipeline ocioso por semanas, o stream raw custa ~US$ 11/mês sem uso: destruir (com a regra IoT e o Firehose) entre fases longas.

### Sustentabilidade
**Atende**: Lambda Graviton (arm64), 1 KPU, recursos sob demanda, retenções curtas (24 h no Kinesis, 7 dias nos logs, expiração de resultados do Athena e de erros), Parquet colunar.
**Lacunas**: stream e Firehose ligados 24/7 para ~12 mensagens/min; arquivos pequenos aumentam requisições e metadados; duas leituras do shard no Flink.

## 4. Aprendizados

1. **Watermark descarta por janela fechada, não por tamanho de atraso.** Leituras 20 s atrasadas foram aceitas; 400 s, descartadas sem aviso; o `n` do Flink bateu exatamente com o previsto (14, 20, 19).
2. **O watermark é por partição da fonte (shard), não por chave.** Uma estação simulada com `ts` no passado chega atrasada em relação ao watermark já empurrado pelas estações reais.
3. **Ausência não é evento.** Silêncio não se detecta com tempo de evento: sem eventos, o watermark congela. Timers de tempo de processamento resolvem, mas não reprocessam o passado: no replay, o silêncio original não foi reconhecido.
4. **Replay é determinístico, o destino não.** Reprocessar com `AT_TIMESTAMP` deu os mesmos números, e duplicou as linhas no sink de arquivos. Exatamente-uma-vez vale por execução; entre execuções, o destino precisa ser idempotente.
5. **Leitores do mesmo shard competem.** 5 `GetRecords`/s por shard, somando todos. Um leitor que não pausa em leituras vazias atrasa os outros (Lambda chegou a 15,6 s de atraso). Métricas: `ReadProvisionedThroughputExceeded` e `IteratorAge`.
6. **Idempotência é o que torna "pelo menos uma vez" seguro.** Escrita condicional no DynamoDB resolveu estado atual e cooldown de alertas com a mesma técnica.
7. **Deduplicar dentro da janela é exato quando a duplicata é a mesma mensagem**: mesmo `ts`, mesma janela, estado liberado ao fechar.
8. **A partition key é a identidade confiável**, porque vem do tópico garantido pela política IoT; o payload não é.
9. **Particionar o data lake pela data do evento** coloca o atrasado no dia certo, ao custo de reescrever partições antigas.
10. **O modo de capacidade do Kinesis é decisão de custo, não só de escala**: on-demand cobra por hora de stream mesmo ocioso.
11. **Managed Flink para Python carrega um único jar**: isso definiu a arquitetura de saída (S3 direto em vez de Firehose).
12. **Erros de planner só aparecem com os valores de produção** (`MINUTE(2)`): testar com os limiares reais, não só com os de teste.
13. **Ligar/desligar tem que ser à prova de esquecimento**: padrão `false`, e parar sempre pelo mesmo caminho (Terraform), para não haver drift.

## 5. Próximos passos sugeridos
1. Correção de segurança do campo `device` (regra IoT sobrescrevendo com `topic(2)`).
2. Fase 3b: Iceberg com `MERGE` (resolve duplicatas no reprocessamento e arquivos pequenos).
3. Snapshots do Flink e side output de atrasados.
4. Alarme contra Flink esquecido ligado; alarmes mínimos da Fase 6.
5. Buffer offline no firmware.
6. App de torra do Buenavista Café reaproveitando IoT Core + Kinesis.
