# Guia passo a passo (diário de construção)

Registro de como o projeto foi construído, um passo por vez, com os comandos, as verificações e o porquê de cada recurso. Para a visão geral e o "como replicar" resumido, veja o [README](../README.md).

Os comandos usam PowerShell e o perfil do AWS CLI definido em `AWS_PROFILE` (ou o perfil `default`). Onde aparece `<ACCOUNT_ID>`, use o ID da sua conta.

## Ambiente de referência

| Item | Valor |
|---|---|
| Região | `us-east-1` |
| Tags | `Project=estacao-iot`, `Owner=<voce>`, `Environment=lab`, `ManagedBy=terraform` |

Opcional, para contas corporativas com restrições de IAM: `iam_role_suffix` (sufixo obrigatório nos nomes dos papéis) e `iam_permissions_boundary_arn` (permissions boundary). As permissões dos papéis são inline (`aws_iam_role_policy`), então não é preciso `iam:CreatePolicy`.

## Passo 1 — Base do Terraform e orçamento

### 1.1 Credenciais

Configure o AWS CLI (SSO recomendado):

```powershell
aws configure sso                         # uma vez: cria o perfil
aws sso login --profile meu-perfil        # a cada sessão
$env:AWS_PROFILE = "meu-perfil"
aws sts get-caller-identity
```

Ative a tag `Project` em **Billing → Cost allocation tags**, para o Budget conseguir filtrar o custo do projeto (a ativação leva até 24 h).
### 1.2 Variáveis

```powershell
cd infra
Copy-Item terraform.tfvars.example terraform.tfvars   # e edite o e-mail
```

### 1.3 Init → plan → apply

```powershell
terraform init                       # baixa o provider e cria .terraform.lock.hcl (versionado)
terraform fmt; terraform validate    # estilo e sintaxe
terraform plan -out passo1.tfplan    # revise o que sera criado
terraform apply passo1.tfplan        # aplica exatamente o plano revisado
```

> Se o Terraform reclamar de `OTEL_TRACES_EXPORTER`, rode `Remove-Item Env:OTEL_TRACES_EXPORTER` na sessão.

### 1.4 Verificação

```powershell
terraform plan    # deve responder "No changes"
aws budgets describe-budget --account-id <ACCOUNT_ID> --budget-name estacao-budget-lab
```

### O que foi criado e por quê

- **`default_tags` no provider**: toda resource que aceita tags recebe as quatro tags sem repetição no código. É isso que permite atribuir custo ao projeto numa conta compartilhada.
- **`estacao-budget-lab`** (US$ 30/mês, filtro `user:Project$estacao-iot`): e-mail a 50%, 80% e 100% do custo real e quando a **previsão** do mês passa de 100%.
  - O Billing atualiza com atraso de até ~24 h, então o alerta não é imediato.
  - O Budget avisa, não bloqueia. Contra o Flink esquecido ligado, o controle é parar a aplicação ao fim de cada sessão.
  - Só conta custo de recurso com tag. Parte do custo de IoT Core (mensagens) não é atribuível por tag.
- **Estado local** (`infra/terraform.tfstate`, fora do git): simples para uma POC de uma pessoa. Se o certificado do dispositivo for gerado pelo Terraform (Passo 2), a chave privada vai para o estado; trate o arquivo como segredo.

## Passo 2 — Identidade do dispositivo no IoT Core

### 2.1 Chave e CSR (uma vez por dispositivo)
```powershell
.\scripts\new-device-csr.ps1 -Device estacao-01   # cria certs/estacao-01/device.key e device.csr
.\scripts\new-device-csr.ps1 -Device estacao-02
```
São duas estações físicas. Cada nome precisa estar em `var.devices` (padrão `["estacao-01", "estacao-02"]`) e ser igual ao `DEVICE_ID` do `secrets.h` da placa correspondente.

### 2.2 Plan → apply
```powershell
cd infra
terraform plan -out passo2.tfplan    # 5 recursos: thing, certificado, politica e dois vinculos
terraform apply passo2.tfplan
```

### 2.3 Certificado no firmware
```powershell
.\scripts\export-device-cert.ps1 -Device estacao-01   # grava device.crt e AmazonRootCA1.pem e mostra o endpoint
```
No `firmware/estacao_firmware/secrets.h`: `MQTT_HOST` = endpoint mostrado, `CA_CERT` = `AmazonRootCA1.pem`, `CLIENT_CERT` = `device.crt`, `CLIENT_KEY` = `device.key`. Depois, `#define MQTT_ENABLED 1` no `.ino` e instale a biblioteca PubSubClient.

### 2.4 Verificação (aceite da Fase 1)
Console IoT Core → **MQTT test client** → assinar `estacao/+/telemetria`. As mensagens devem chegar a cada 10 s, com `ts` atual e `seq` crescente.

### O que foi criado e por quê
- **Chave gerada localmente, CSR para o IoT Core** (`aws_iot_certificate.csr`): a chave privada não passa pela AWS nem pelo estado do Terraform. Com `aws_iot_certificate` sem CSR, a AWS gera o par e a chave fica gravada no `tfstate`.
- **Uma política para todos os dispositivos** (`estacao-device-policy-lab`), com variáveis de política: `iot:Connect` só com client ID igual ao nome do thing vinculado ao certificado (`iot:Connection.Thing.IsAttached`), e `iot:Publish` só em `estacao/<thing>/telemetria`. Sem `Subscribe`/`Receive`: o dispositivo só publica. Se um certificado vazar, ele só serve para publicar no tópico do próprio dispositivo, nunca no de outro.
- **Endpoint `iot:Data-ATS`**: assinado pela Amazon Root CA 1, que é a CA gravada no firmware.
- Para revogar um dispositivo: remova-o de `var.devices` e aplique (o certificado é desativado e apagado).

## Passo 3 — IoT Core → Kinesis (Fase 2, parte 1)

```
estacao/<thing>/telemetria ──regra IoT (SQL + ingest_ts)──> Kinesis estacao-telemetria-raw-lab (1 shard)
                                     └─ falha ao gravar ──> CloudWatch Logs /aws/iot/estacao_telemetria_raw_lab/errors
```

### 3.1 Plan → apply
```powershell
cd infra
terraform plan -out passo3.tfplan    # 5 recursos: stream, papel, politica inline, log group e regra
terraform apply passo3.tfplan
```

### 3.2 Verificação
```powershell
.\scripts\read-kinesis.ps1                       # registros dos ultimos 5 min
.\scripts\read-kinesis.ps1 -From LATEST -Follow  # acompanha ao vivo (Ctrl+C para sair)
```
Cada linha mostra o shard, a partition key (nome do thing), o `seq`, a latência de ingestão e o JSON com `ingest_ts`.

Métricas (CloudWatch → Metrics → Kinesis → Stream metrics, 1–2 min de atraso): `IncomingRecords` e `IncomingBytes`. Erros da regra: log group `/aws/iot/estacao_telemetria_raw_lab/errors` (deve ficar vazio).

### O que foi criado e por quê
- **Stream provisioned, 1 shard, 24 h de retenção, KMS `aws/kinesis`**: custo fixo de ~US$ 0,015/h. A chave gerenciada pela AWS não tem custo mensal e dispensa política de chave.
- **SQL da regra** `SELECT *, timestamp() AS ingest_ts FROM 'estacao/+/telemetria'`: `+` casa um nível do tópico (as duas estações). `timestamp()` é a chegada no IoT Core em **milissegundos**; o `ts` do ESP32 está em **segundos**. A diferença é a latência de ingestão somada ao erro do relógio do ESP32.
- **Partition key `${topic(2)}`**: o Kinesis calcula MD5 da chave para escolher o shard. Mesma estação → mesmo shard → ordem preservada por estação, que é o que as janelas do Flink precisam. A chave vem do tópico (garantido pela política IoT), não do campo `device` do payload.
- **Papel `estacao-iot-rule-lab`**: assumido pelo IoT Core. A confiança exige `aws:SourceAccount` e `aws:SourceArn` da regra (proteção contra *confused deputy*). A política inline só permite `kinesis:PutRecord` neste stream e escrita neste log group.
- **`error_action`**: se o PutRecord falhar (throttling, permissão), a mensagem vai para o CloudWatch Logs em vez de sumir sem aviso. Sem ela, a falha só aparece como contagem na métrica `Failure` do IoT, sem a mensagem nem o motivo.
- Pausar o custo entre sessões: `terraform destroy -target aws_iot_topic_rule.telemetria_raw -target aws_kinesis_stream.raw` (os dados retidos são perdidos). Um `terraform apply` recria tudo.

## Passo 4 — Kinesis → Lambda → DynamoDB (Fase 2, parte 2)

```
Kinesis raw ──event source mapping (lotes por shard)──> Lambda estacao-estado-atual-lab ──PutItem condicional──> DynamoDB estacao-estado-atual-lab
```

### 4.1 Init (uma vez: novo provider `archive`) → plan → apply
```powershell
cd infra
terraform init                       # instala hashicorp/archive e atualiza o .terraform.lock.hcl
terraform plan -out passo4.tfplan    # 6 recursos: tabela, papel, politica inline, log group, funcao e event source mapping
terraform apply passo4.tfplan
```

### 4.2 Verificação
```powershell
# Estado atual: um item por estacao, com seq mudando a cada ~10 s
aws dynamodb scan --table-name estacao-estado-atual-lab --output table

# Saude do consumidor: State=Enabled e LastProcessingResult=OK
aws lambda list-event-source-mappings --function-name estacao-estado-atual-lab --query "EventSourceMappings[].{State:State,Last:LastProcessingResult}"

# Logs da funcao, ao vivo (uma linha "lote=... gravados=..." por invocacao)
aws logs tail /aws/lambda/estacao-estado-atual-lab --follow
```
No console: DynamoDB → Tables → `estacao-estado-atual-lab` → **Explore table items**; Lambda → `estacao-estado-atual-lab` → **Monitor** (`IteratorAge` mostra quanto a Lambda está atrás da ponta do stream).

### O que foi criado e por quê
- **Event source mapping**: consumidor do stream gerenciado pela Lambda. Ele faz o polling (`GetRecords`) com o papel **da função** e invoca a Lambda com lotes de até 100 registros, um lote por shard por vez. Com 1 shard, há no máximo uma invocação simultânea e a ordem é preservada.
- **`starting_position = LATEST`**: começa da ponta do stream. `TRIM_HORIZON` reprocessaria as 24 h retidas.
- **Tratamento de erro**: sem configuração, um registro que sempre falha bloqueia o shard até expirar (24 h), porque o Kinesis entrega em ordem. Aqui: `ReportBatchItemFailures` (a função diz a partir de qual registro reenviar), `bisect_batch_on_function_error` (divide o lote para isolar o registro ruim), 3 retentativas e descarte após 1 h. Registro malformado é logado e ignorado pela própria função, porque reenviá-lo não resolve. Sem destino on-failure (SQS/SNS), registro esgotado é perdido; para o estado atual isso é aceitável.
- **Escrita condicional** (`ts`/`seq` maiores que os guardados): o Kinesis entrega **pelo menos uma vez**, então o mesmo registro pode chegar de novo numa retentativa. A condição torna a gravação idempotente e impede que um registro atrasado sobrescreva um mais novo.
- **Chave `device` = partition key do Kinesis** (`topic(2)`), não o campo do payload.
- **Atributos de latência** no item: `ingest_ts` (IoT Core), `kinesis_arrival_ts` (Kinesis) e `processed_ts` (Lambda), todos em ms. `missing` lista sensores que falharam na leitura.
- **DynamoDB on-demand**: sem capacidade a planejar; ~12 gravações/min custam centavos por mês.

## Passo 5 — Data lake: Firehose → S3 (Parquet) → Glue → Athena (Fase 3)

```
Kinesis raw ──Firehose──> JQ: dt = data(ts) ──buffer 5 min──> JSON→Parquet ──> s3://estacao-datalake-lab-<conta>/telemetria/raw/dt=YYYY-MM-DD/
                                                    │ (schema)                                   │
                                     Glue: estacao_lab.telemetria_raw  <──── Athena (workgroup estacao-lab)
```

### 5.1 Plan → apply
```powershell
cd infra
terraform plan -out passo5.tfplan    # 13 recursos: bucket (+4 configs), banco e tabela Glue, workgroup, papel, politica, logs (2), Firehose
terraform apply passo5.tfplan
```

### 5.2 Verificação (o primeiro arquivo aparece ~5 min depois do apply)
```powershell
$b = terraform output -raw datalake_bucket
aws firehose describe-delivery-stream --delivery-stream-name estacao-telemetria-raw-s3-lab --query "DeliveryStreamDescription.DeliveryStreamStatus"   # ACTIVE
aws s3 ls "s3://$b/telemetria/raw/" --recursive --human-readable                                                                     # arquivos .parquet em dt=.../
aws s3 ls "s3://$b/errors/" --recursive                                                                                               # deve ficar vazio
```
No console Athena (**Query editor**): workgroup **`estacao-lab`**, banco **`estacao_lab`**, e rode as consultas de [sql/athena/01_telemetria_raw.sql](../sql/athena/01_telemetria_raw.sql). A primeira é o aceite da Fase 3.

Pela CLI (mostra também os bytes lidos, que é o que o Athena cobra):
```powershell
.\scripts\athena-query.ps1 "SELECT device, count(*) AS n FROM telemetria_raw WHERE dt = '2026-12-28' GROUP BY device"
```

O Firehose começa a ler da ponta do stream: leituras anteriores à criação dele não vão para o S3, mesmo que ainda estejam nas 24 h retidas no Kinesis.

### O que foi criado e por quê
- **Firehose com o Kinesis como fonte**: terceiro consumidor do stream (além da Lambda e do `read-kinesis.ps1`), com cursor próprio. Ele entrega pelo menos uma vez: duplicatas são possíveis e aparecem na consulta 3.
- **Particionamento dinâmico pela data do evento**: uma consulta JQ (`.ts | strftime("%Y-%m-%d")`) extrai `dt` de cada registro, e o prefixo `dt=!{partitionKeyFromQuery:dt}/` cria pastas no estilo Hive. Um registro atrasado vai para o dia em que foi **medido**, não o dia em que chegou. Registro sem `ts` falha na consulta JQ e vai para `errors/`.
- **Buffer de 300 s / 64 MB**: o Firehose junta registros e grava quando um dos dois limites é atingido. Aqui é sempre o tempo, então ~288 arquivos pequenos por dia. É o problema que a compactação e o Iceberg (Fase 3b) resolvem. `firehose_buffer_seconds` vai de 60 a 900.
- **Conversão JSON → Parquet (Snappy)**: o Firehose usa as colunas da tabela do Glue como schema. Formato colunar: o Athena lê só as colunas da consulta. Campo do JSON que não está na tabela é descartado; coluna sem valor fica `NULL` (é assim que a omissão de leitura inválida do firmware aparece).
- **Partition projection**: o Athena calcula as partições `dt` pelas propriedades da tabela (`projection.dt.*`). Não precisa de crawler nem de `MSCK REPAIR TABLE`, e não há partições para registrar a cada dia.
- **Workgroup `estacao-lab`**: resultados em `athena-results/` (expiram em 7 dias) e corte de 1 GB lido por consulta como guardrail de custo.
- **Bucket**: acesso público bloqueado, SSE-S3, política que nega acesso sem TLS, ciclo de vida para resultados do Athena, erros do Firehose e uploads incompletos.

## Passo 6 — Managed Flink: agregados de 5 min em tempo de evento (Fase 4, parte 1)

```
Kinesis raw ──Flink (PyFlink, Flink SQL)──> watermark (ts - 30 s) ──> dedup (device, seq) ──> janela tumbling 5 min ──> S3 agregados/5min/dt=.../ (JSON)
                                                                                                                       └──> Glue estacao_lab.agregados_5min ──> Athena
```

> **Custo:** a aplicação cobra ~US$ 0,23/h enquanto está RUNNING (1 KPU do job + 1 KPU de orquestração, US$ 0,11/KPU-h). Parada não cobra KPU. **Encerre toda sessão.**

### 6.1 Preparar (uma vez)
```powershell
.\scripts\fetch-flink-deps.ps1     # baixa o conector Kinesis (jar SQL) para flink/estacao_job/lib/ e confere o SHA-1
cd infra
terraform plan -out passo6.tfplan  # 7 recursos: zip no S3, papel, politica, logs (2), aplicacao (parada) e tabela Glue
terraform apply passo6.tfplan
```

### 6.2 Sessão de streaming (ligar → usar → desligar)
```powershell
terraform apply -var flink_session=true   # inicia (~2 min ate RUNNING)
# ... sessao ...
terraform apply                           # PARA a aplicacao (flink_session volta ao padrao false)
```
Como o padrão é `false`, qualquer `terraform apply` sem a variável encerra a sessão. Esquecer a variável desliga, nunca liga.

Status: `aws kinesisanalyticsv2 describe-application --application-name estacao-flink-lab --query ApplicationDetail.ApplicationStatus`

### 6.3 Verificação
```powershell
aws s3 ls s3://estacao-datalake-lab-<ACCOUNT_ID>/agregados/5min/ --recursive
.\scripts\athena-query.ps1 "SELECT device, window_start, n, duplicatas, perdas, p_media, p_min, p_max, tb_media FROM agregados_5min WHERE dt = '2026-12-28' ORDER BY window_start DESC"
```
No console: Managed Apache Flink → `estacao-flink-lab` → **Open Apache Flink dashboard** (grafo do job, watermarks por operador, checkpoints). Logs: `/aws/kinesis-analytics/estacao-flink-lab`.

### O que foi criado e por quê
- **Tempo de evento e watermark**: `event_time = TO_TIMESTAMP_LTZ(ts, 0)` e `WATERMARK FOR event_time AS event_time - 30 s`. O watermark é a afirmação "não virão mais eventos anteriores a este instante". A janela `[10:00, 10:05)` fecha quando chega um evento com `ts` acima de 10:05:30. Evento que chega depois disso é descartado (atrasado demais). Ajuste: `flink_watermark_seconds`.
- **Deduplicação por `(device, seq)` dentro da janela**: uma duplicata é a mesma mensagem, com o mesmo `ts`, e cai sempre na mesma janela. Por isso agrupar por `(janela, device, seq)` deduplica de forma exata, e o estado some quando a janela fecha (sem TTL a configurar).
- **Janela em cascata**: a etapa 2 é outra janela tumbling sobre o `window_time` da etapa 1, que calcula `n`, `duplicatas`, `perdas` (lacunas de `seq`) e média/mínimo/máximo.
- **Filesystem sink no S3 com checkpoint**: o Flink grava partes "em andamento" (ocultas) e só as confirma no checkpoint (padrão de 60 s). É assim que o sink de arquivos tem garantia exatamente-uma-vez. Consequência: um agregado aparece no S3 entre 5 min + 30 s e ~7 min depois do início da janela.
- **Por que S3 direto e não Firehose para os agregados**: o Managed Flink para Python carrega um único jar de dependências (`jarfile`). Usar o conector do Firehose junto com o do Kinesis exigiria montar um uber-jar com Maven. O filesystem sink já vem no Flink, não tem custo por hora e ensina a relação entre checkpoint e entrega.
- **Paralelismo 1, 1 KPU, sem autoscaling, sem snapshots**: o mínimo. Cada início lê a partir de `LATEST` e começa sem estado (snapshots entram no Passo 8).
- **Terceiro consumidor do shard**: Lambda, Firehose e Flink dividem o limite de 5 `GetRecords`/s do shard. Métrica a observar no Kinesis: `ReadProvisionedThroughputExceeded`. A alternativa, se aparecer, é o *enhanced fan-out* (EFO), que dá 2 MB/s dedicados por consumidor.

## Passo 7a — Alertas: queda de pressão e sensores divergentes → SNS (Fase 4, parte 2)

```
Flink ──┬── agregados 5 min ──> S3 (Passo 6)
        ├── temp_divergente (>= 3 leituras com |temp_bmp - temp_dht| > 4 C na janela) ──┐
        └── queda_pressao (OVER 180 min: max(p_media) - p_media atual > 3 hPa) ─────────┴──> Kinesis estacao-alertas-lab (só na sessão)
                                                                                                └──> Lambda (cooldown 60 min, DynamoDB) ──> SNS ──> e-mail
```

### 7a.1 Aplicar e iniciar a sessão
```powershell
cd infra
terraform apply -var flink_session=true
```
Confirme a assinatura do SNS pelo link no e-mail "AWS Notification - Subscription Confirmation".

> Se a aplicação foi parada pelo **console**, o Terraform não percebe (no estado dele, `start_application` continua `true`) e não a reinicia. Inicie pela CLI: `aws kinesisanalyticsv2 start-application --application-name estacao-flink-lab`. Para não cair nisso, encerre sempre com `terraform apply`.

### 7a.2 Teste com estação simulada e limiares baixos
```powershell
terraform apply -var flink_session=true -var pressure_window_minutes=15 -var pressure_drop_hpa=0.5
.\scripts\simulate-device.ps1 -Minutes 25 -DropPerMinute 0.1 -TempDiff 6    # na raiz do repositório
.\scripts\read-kinesis.ps1 -Stream estacao-alertas-lab -From TRIM_HORIZON   # alertas emitidos pelo Flink
aws logs tail /aws/lambda/estacao-alertas-lab --follow   # enviados / suprimidos pelo cooldown
```
Esperado: `temp_divergente` cerca de 6 min após o início e `queda_pressao` cerca de 16 min após. Um e-mail de cada; as repetições a cada 5 min aparecem como `suprimidos_cooldown`. O teste com hardware real da regra de temperatura: aquecer o DHT11 com a mão.

### 7a.3 Encerrar
```powershell
terraform apply    # para o Flink, destrói o stream de alertas e o consumidor, e volta os limiares ao padrão
```
> Se o apply falhar com `Could not execute application`, o job quebrou ao montar o grafo: procure `Caused by` no log `/aws/kinesis-analytics/estacao-flink-lab`. O Managed Flink devolve a aplicação para READY. Exemplo real: `INTERVAL '180' MINUTE` estoura a precisão padrão `MINUTE(2)`; o teste com 15 min passou e o erro só apareceu ao voltar para 180 (o planner também recusa `MINUTE(4)`; corrigido com `INTERVAL '3:00' HOUR TO MINUTE`).

### O que foi criado e por quê
- **Um job, três saídas (`STATEMENT SET`)**: os três `INSERT` (S3, alerta de temperatura, alerta de pressão) viram um único grafo que lê o stream uma vez. Sem o statement set, cada `INSERT` seria um job separado, cada um lendo o shard.
- **Regra de temperatura sobre a janela**: cada leitura recebe a marca `suspeita` na etapa de deduplicação, e o agregado conta `suspeitas`. O alerta exige 3 ou mais na janela: uma leitura ruim isolada do DHT11 não gera e-mail. `suspeitas` também foi para a tabela `agregados_5min`.
- **Regra de pressão com janela OVER**: para cada agregado de 5 min, `MAX(p_media) OVER (PARTITION BY device ORDER BY t RANGE BETWEEN INTERVAL '180' MINUTE PRECEDING AND CURRENT ROW)`. Diferente de TUMBLE/HOP, a OVER emite uma linha por linha de entrada. Compara o pico das últimas 3 h com a média atual (queda a partir do máximo, não do primeiro valor). Só alerta com ao menos 80% das janelas esperadas, para não disparar logo após o início do job.
- **Stream de alertas efêmero**: `count = var.flink_session ? 1 : 0`. Nasce com a sessão e morre ao encerrá-la. A Lambda lê desde `TRIM_HORIZON`, porque o stream é novo a cada sessão. As políticas usam o ARN montado, então não dependem de o stream existir.
- **Cooldown na Lambda**: o Flink reemite o alerta a cada janela enquanto a condição dura. A Lambda grava `(estacao#tipo, enviado_em)` com escrita condicional ("só se o último envio foi há mais de 60 min") **antes** de publicar no SNS; se o publish falhar, apaga a reserva e devolve o registro para nova tentativa. O TTL do DynamoDB limpa as linhas vencidas.
- **Simulador** (`scripts/simulate-device.ps1`): grava direto no Kinesis raw com `ts` = agora. O watermark é por shard, não por estação: leituras simuladas com `ts` no passado chegariam atrás do watermark já empurrado pelas estações reais e seriam descartadas.

## Passo 7b — Estação silenciosa: API DataStream com timers (Fase 4, parte 3)

```
telemetria_raw (Table) ──to_data_stream──> key_by(device) ──> DetectaSilencio (estado + timer de processamento)
                                                                  ├── sem leitura há N min ──> estacao_silenciosa ──┐
                                                                  └── voltou a publicar    ──> estacao_retomou    ──┴──from_data_stream──> INSERT INTO alertas
```

### 7b.1 Aplicar e testar (limiar de 3 min e estação simulada)
```powershell
cd infra
terraform apply -var flink_session=true -var silence_minutes=3
cd ..
.\scripts\simulate-device.ps1 -Minutes 2      # publica 2 min e para: ~3 min depois chega "Estacao sem enviar dados"
# espere o e-mail, depois:
.\scripts\simulate-device.ps1 -Minutes 1      # volta a publicar: chega "Estacao voltou a enviar dados"
```
Encerrar (para o Flink, remove o stream de alertas e volta `silence_minutes` ao padrão de 10 min):
```powershell
cd infra
terraform apply
```

### O que foi criado e por quê
- **Por que não em SQL**: as janelas do Flink SQL andam com o watermark, e o watermark só anda quando chegam eventos. Uma estação que para de publicar não gera evento; se todas param, o watermark congela e nenhuma janela fecha. Detectar ausência exige um relógio que avance sozinho: o **tempo de processamento**.
- **`KeyedProcessFunction`**: depois de `key_by(device)`, cada estação tem estado próprio (`ultimo_ts`, `timer`, `silenciosa`), guardado pelo Flink e incluído no checkpoint. A cada leitura, a função apaga o timer anterior e agenda outro para agora + N min. Se o timer dispara, não houve leitura nesse intervalo: emite `estacao_silenciosa` uma vez e marca a estação. A próxima leitura emite `estacao_retomou` e rearma o timer.
- **Table ↔ DataStream no mesmo job**: `StreamTableEnvironment` converte a consulta SQL em DataStream (`to_data_stream`), aplica a função Python e converte o resultado de volta (`from_data_stream`) para entrar no mesmo `STATEMENT SET` e no mesmo sink `alertas`.
- **Custo da mistura**: o ramo DataStream gera uma segunda leitura do shard (o planner não compartilha a fonte entre o plano SQL e a conversão). Com Lambda, Firehose e duas leituras do Flink, o shard tem quatro leitores dividindo 5 `GetRecords`/s; observe `ReadProvisionedThroughputExceeded`. A função Python também roda num processo Python ao lado da JVM, com serialização entre eles.
- **Limitações**: estação que nunca publicou desde o início do job não tem estado e não gera alerta. Sem snapshots, cada reinício do job zera o estado (Passo 8).

### Achado: throttling de leitura no shard raw
Medido no CloudWatch (`AWS/Kinesis`, stream raw, somas a cada 10 min):

| Período | Leitores | `GetRecords.Success` | `ReadProvisionedThroughputExceeded` | `IteratorAge` máx. da Lambda estado-atual |
|---|---|---|---|---|
| Flink parado | Lambda + Firehose | ~870 | 0 | ~1,6 s |
| Sessão 7a | + 1 leitura do Flink | ~5.300 | ~1.900 | ~4,6 s |
| Sessão 7b | + 2 leituras do Flink | ~6.200 | ~2.700 | ~15,6 s |

O limite é 5 `GetRecords`/s por shard, somando todos os leitores. O leitor *polling* do conector 5.0.0 refaz o `GetRecords` sem pausa quando não há registros novos, e cada leitura do Flink ocupa quase todo o limite sozinha. Os outros consumidores recebem `ProvisionedThroughputExceeded`, tentam de novo e atrasam (a Lambda chegou a 15 s de atraso). Nada se perde, mas o atraso cresce.

Saídas possíveis (Passo 8): conector 5.1.0, que tem `source.reader.empty-records-fetch-interval` (pausa entre leituras vazias); uma única leitura da fonte para os dois ramos do job; ou *enhanced fan-out* (EFO) para o Flink, com 2 MB/s dedicados por consumidor e custo por shard-hora.

## Passo 8 — Throttling, atraso, desordem e reprocessamento (Fase 4, parte 4)

### 8.1 Throttling: conector 5.1.0 com pausa entre leituras vazias
```powershell
.\scripts\fetch-flink-deps.ps1     # baixa o 5.1.0-1.20 e remove o 5.0.0 de lib/
cd infra
terraform apply -var flink_session=true
```
`source.reader.empty-records-fetch-interval = 2 s` (variável `flink_empty_fetch_interval`; padrão do conector 250 ms). Medido no stream raw (somas a cada 10 min):

| Sessão | Leitores | `GetRecords.Success` | `ReadProvisionedThroughputExceeded` | `IteratorAge` máx. Lambda |
|---|---|---|---|---|
| 7b (conector 5.0.0) | Lambda + Firehose + 2 Flink | ~6.200 | ~2.700 | 15,6 s |
| 8 (5.1.0, pausa de 2 s) | os mesmos | ~1.000–1.750 | **0** | 1,9 s (igual ao Flink parado) |

### 8.2 Atraso e desordem
```powershell
.\scripts\simulate-device.ps1 -Minutes 15 -LateEvery 3 -LateSeconds 20 -VeryLateEvery 5 -VeryLateSeconds 400
```
A cada 3ª leitura o `ts` vem 20 s no passado; a cada 5ª, 400 s. Comparação entre o que chegou (Firehose, `telemetria_raw`) e o que o Flink contou (`agregados_5min`), por janela do `ts`:

| Janela | Chegaram | No tempo | Atrasadas 20 s | Atrasadas 400 s | Esperado no Flink | `n` do Flink |
|---|---|---|---|---|---|---|
| 16:50 | 4 | 0 | 0 | 4 | 0 | (sem janela) |
| 16:55 | 19 | 9 | 5 | 5 | 14 | **14** |
| 17:00 | 25 | 13 | 7 | 5 | 20 | **20** |
| 17:05 | 19 | 13 | 6 | 0 | 19 | **19** |

- **20 s de atraso: aceitas.** O watermark é `max(ts) - 30 s`; a janela delas ainda estava aberta. Fora de ordem não é problema enquanto a janela não fechou.
- **400 s de atraso: descartadas.** A janela delas fechou ~6 min antes. A de 16:50 nem existe no Flink: só recebeu leituras atrasadas demais. O Flink não avisa: elas só aparecem como `perdas` (lacunas de `seq`), indistinguíveis de mensagens que não chegaram. Para separar os dois casos, a alternativa é uma *side output* de atrasados (API DataStream) ou o `allowed lateness`, que reabre a janela e emite uma atualização.
- O que decide é **a janela estar aberta**, não o tamanho do atraso: uma leitura de 110 s de atraso seria aceita se caísse numa janela ainda aberta.

### 8.3 Reprocessamento com `AT_TIMESTAMP`
```powershell
terraform apply -var flink_session=true -var flink_start_position=AT_TIMESTAMP -var flink_start_timestamp=2026-12-29T16:45:00.000Z
```
O job reinicia (sem snapshot) e relê o shard desde 16:45, dentro das 24 h de retenção.

- **Resultado determinístico**: as janelas recalculadas tiveram exatamente o mesmo `n` (14, 20, 19). O shard guarda os registros na ordem de chegada; o watermark evolui da mesma forma e as mesmas leituras são descartadas.
- **Duplicatas no destino**: cada janela ficou com 2 linhas em `agregados_5min`, em 2 arquivos. O filesystem sink só acrescenta: exatamente-uma-vez vale dentro de uma execução (checkpoint), não entre execuções. Para reprocessar sem duplicar, o destino precisa ser idempotente (Iceberg com `MERGE`/upsert, Fase 3b) ou a consulta precisa deduplicar por `(device, window_start)`.
- **Timers de tempo de processamento não reprocessam o passado**: no replay, todas as leituras "chegam agora". A regra de silêncio não reconheceu o silêncio original da `estacao-sim`; ela agendou o timer a partir do horário do replay e disparou 10 min depois ("sem leituras há 17 min"). Regras de tempo de processamento dependem de quando o job roda.
- Encerrar com `terraform apply` volta a posição para `LATEST`.