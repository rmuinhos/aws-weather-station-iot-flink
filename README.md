# Estação meteorológica IoT com stream processing na AWS (ESP32 + Kinesis + Apache Flink)

Duas estações com ESP32 medem pressão, temperatura e umidade e publicam a cada 10 s no AWS IoT Core. A partir daí, um pipeline de streaming mantém o estado atual de cada estação, grava o histórico num data lake consultável com SQL e roda regras em tempo real no **Amazon Managed Service for Apache Flink**: agregados de 5 min, tendência de queda de pressão (indício de frente fria), divergência entre sensores e estação silenciosa, com alerta por e-mail.

O projeto é um laboratório de **stream processing**: tempo de evento, watermarks, janelas, estado, timers, reprocessamento e idempotência, com um caso real e barato. Toda a infraestrutura está em Terraform, e o custo de manter o ambiente pausado fica em torno de US$ 11/mês.

> Documentação em português. Código, nomes de recursos e identificadores em inglês ou sem acentos.

---

## Arquitetura

```mermaid
flowchart LR
    subgraph Estacoes["Estações (ESP32 + BMP180 + DHT11 + OLED)"]
        E1[estacao-01]
        E2[estacao-02]
    end

    E1 & E2 -- "MQTT/TLS<br/>certificado X.509 por estação" --> IOT[AWS IoT Core]
    IOT -- "regra SQL<br/>+ ingest_ts" --> KR[(Kinesis Data Streams<br/>raw · 1 shard)]

    KR --> L1[Lambda<br/>estado atual] --> DDB[(DynamoDB<br/>último estado)]
    KR --> FH[Firehose<br/>JSON → Parquet] --> S3R[(S3<br/>dt = data do evento)]
    KR --> FL[Managed Flink<br/>PyFlink · Flink SQL + DataStream]

    FL -- "agregados 5 min" --> S3A[(S3 JSON)]
    FL -- "alertas" --> KA[(Kinesis<br/>alertas)] --> L2[Lambda<br/>cooldown] --> SNS[SNS] --> MAIL[E-mail]

    S3R & S3A --> GLUE[Glue Data Catalog] --> ATH[Athena]
```

| Camada | Serviço | O que faz |
|---|---|---|
| Ingestão | AWS IoT Core | MQTT com TLS mútuo. Uma política para todas as estações, usando variáveis de thing: cada certificado só conecta como o próprio thing e só publica no próprio tópico. |
| Streaming | Kinesis Data Streams | Stream `raw` provisionado com 1 shard e retenção de 24 h. A partition key é o nome do thing, então cada estação fica em ordem no shard. |
| Estado atual | Lambda + DynamoDB | Grava o último estado de cada estação com escrita condicional por `(ts, seq)`: retentativas e registros atrasados não "voltam no tempo". |
| Data lake | Firehose + S3 + Glue + Athena | Parquet particionado pela **data do evento** (particionamento dinâmico com JQ), *partition projection* e workgroup com limite de bytes lidos por consulta. |
| Processamento | Managed Service for Apache Flink (Flink 1.20, PyFlink) | Deduplicação, janelas tumbling e OVER, regras de qualidade e timers. Roda só durante as sessões de estudo. |
| Alertas | Kinesis + Lambda + SNS | Stream de alertas que só existe durante a sessão. A Lambda aplica cooldown por estação e tipo de alerta e envia e-mail. |

### Regras no Flink

| Regra | Como funciona |
|---|---|
| Agregados de 5 min | Janela tumbling em tempo de evento, com watermark de `ts - 30 s`. Calcula média, mínimo, máximo, perdas e duplicatas. |
| Deduplicação | Agrupa por `(janela, device, seq)` em cascata antes de agregar. Uma duplicata tem o mesmo `ts` e cai na mesma janela, então a deduplicação é exata e o estado é liberado quando a janela fecha. |
| Queda de pressão | Janela **OVER** de 3 h por estação: alerta quando o máximo da janela menos a média atual passa de 3 hPa. |
| Sensores divergentes | Alerta quando 3 ou mais leituras na janela têm `\|temp_bmp - temp_dht\| > 4 °C`. Uma leitura ruim isolada do DHT11 não dispara. |
| Estação silenciosa | API **DataStream**: `KeyedProcessFunction` com **timer de tempo de processamento** por estação. Avisa também quando a estação volta a publicar. |

As três saídas formam um único job (`STATEMENT SET`). A regra de silêncio passa de Table para DataStream e volta para Table dentro do mesmo job.

---

## Hardware

### Lista de materiais (por estação)

| Item | Observação |
|---|---|
| ESP32 DevKit V1 (WROOM-32, 30 pinos) | Wi-Fi 2,4 GHz e MQTT/TLS |
| BMP180 (GY-68) | Pressão e temperatura, I2C, endereço `0x77`, 3,3 V |
| DHT11 | Umidade e temperatura. A versão de 4 pinos sem placa precisa de pull-up de 10 kΩ no DATA. |
| OLED SSD1306 128x64 I2C | Opcional: mostra as leituras e o status do Wi-Fi/MQTT. Endereço `0x3C`. |
| Protoboard, jumpers, resistor de 10 kΩ, cabo micro-USB | |

### Ligação

![Diagrama de ligação: ESP32, BMP180, DHT11 e OLED](docs/diagram-esp32-weather-station.png)

| Componente | Pino | ESP32 |
|---|---|---|
| BMP180 | VCC / GND | 3V3 / GND |
| BMP180 | SDA / SCL | GPIO 21 / GPIO 22 (barramento `Wire`) |
| DHT11 | VCC / GND | 3V3 / GND |
| DHT11 | DATA | GPIO 4, com pull-up de 10 kΩ para 3V3 |
| OLED SSD1306 | VDD / GND | 3V3 / GND |
| OLED SSD1306 | SDA / SCK | GPIO 25 / GPIO 26 (segundo barramento, `Wire1`) |

O OLED fica num barramento I2C separado do BMP180. Afaste os sensores 10 a 15 cm da placa: o aquecimento do ESP32 distorce temperatura e umidade. Mais detalhes em [docs/circuito-esp32.md](docs/circuito-esp32.md).

### Payload publicado

Tópico `estacao/{thing}/telemetria`, a cada 10 s:

```json
{"device":"estacao-01","ts":1798468188,"seq":3853,"pressure_hpa":919.7,"temp_bmp":29.4,"temp_dht":29.8,"humidity":60}
```

- `ts`: epoch em segundos, do relógio do ESP32 sincronizado por NTP. É o **tempo de evento** do pipeline.
- `seq`: contador persistido na flash, que permite detectar perdas, duplicatas e desordem.
- Leitura inválida de sensor: o campo é omitido, nunca enviado como zero.

---

## Estrutura do repositório

```
firmware/estacao_firmware/   sketch Arduino (secrets.h fora do git; modelo em secrets.example.h)
firmware/sensor_test_v1/     teste de bancada dos sensores
infra/                       Terraform: toda a infraestrutura AWS
flink/estacao_job/           job PyFlink (main.py; o jar do conector é baixado por script)
lambdas/                     estado_atual/ e alertas/ (Python 3.13, arm64)
scripts/                     certificados, leitura do Kinesis, Athena, simulador e custo (PowerShell)
sql/athena/                  consultas de exemplo
docs/                        guia passo a passo, fechamento (custo, Well-Architected, aprendizados), contexto e circuito
```

---

## Como replicar

### Pré-requisitos
- Conta AWS e AWS CLI v2 configurado (SSO recomendado: `aws configure sso`, `aws sso login`, `$env:AWS_PROFILE = "meu-perfil"`).
- Terraform 1.10 ou superior.
- PowerShell 7 e OpenSSL (o do Git for Windows serve).
- Arduino IDE com o core ESP32 e as bibliotecas `Adafruit BMP085 Library`, `DHT sensor library`, `Adafruit SSD1306`, `Adafruit GFX` e `PubSubClient` (Nick O'Leary).
- Ative a tag `Project` em **Billing → Cost allocation tags**, para o Budget filtrar o custo do projeto.

Os scripts usam o perfil de `AWS_PROFILE` (ou `default`). A região é `us-east-1`.

### 1. Chaves e CSRs das estações
A chave privada é gerada na sua máquina e nunca vai para a AWS nem para o estado do Terraform: o IoT Core recebe só o CSR.

```powershell
.\scripts\new-device-csr.ps1 -Device estacao-01
.\scripts\new-device-csr.ps1 -Device estacao-02
```

### 2. Conector Kinesis do Flink
```powershell
.\scripts\fetch-flink-deps.ps1     # baixa flink-sql-connector-aws-kinesis-streams 5.1.0-1.20 e confere o SHA-1
```

### 3. Infraestrutura
```powershell
cd infra
Copy-Item terraform.tfvars.example terraform.tfvars   # defina budget_email (e, se quiser, devices, owner, aws_profile)
terraform init
terraform plan -out tfplan
terraform apply tfplan
```
Esse apply cria tudo **com o Flink parado**. Confirme a assinatura do SNS pelo e-mail "AWS Notification - Subscription Confirmation".

Contas com restrições de IAM podem usar `iam_role_suffix` e `iam_permissions_boundary_arn`.

### 4. Certificados no firmware
```powershell
cd ..
.\scripts\export-device-cert.ps1 -Device estacao-01   # grava device.crt e AmazonRootCA1.pem e mostra o endpoint MQTT
```
1. Copie `firmware/estacao_firmware/secrets.example.h` para `secrets.h`.
2. Preencha o Wi-Fi, o `DEVICE_ID` (igual ao nome do thing), o `MQTT_HOST` e os três PEMs da pasta `certs/estacao-01/`.
3. No `.ino`, defina `#define MQTT_ENABLED 1` e grave a placa.

Repita para cada estação: cada placa usa o próprio certificado e o próprio `DEVICE_ID`.

Para verificar, abra o console do IoT Core, entre no **MQTT test client** e assine `estacao/+/telemetria`.

### 5. Verificar o pipeline sem o Flink
```powershell
.\scripts\read-kinesis.ps1 -From LATEST -Follow                                       # registros chegando no stream raw
aws dynamodb scan --table-name estacao-estado-atual-lab --output table                 # último estado por estação
.\scripts\athena-query.ps1 "SELECT device, count(*) AS n FROM telemetria_raw WHERE dt = '2026-12-29' GROUP BY device"
```
O Firehose grava no S3 a cada 5 min. Veja mais consultas em [sql/athena/01_telemetria_raw.sql](sql/athena/01_telemetria_raw.sql).

### 6. Sessão de streaming com o Flink
```powershell
cd infra
terraform apply -var flink_session=true    # inicia o Flink e cria o stream de alertas (~US$ 0,25/h)
# ... estude, teste, consulte ...
terraform apply                            # ENCERRA: para o Flink e destrói o stream de alertas
```
O padrão é `flink_session = false`: um `apply` sem a variável sempre desliga. Encerre sempre pelo Terraform, não pelo console. Se você parar pelo console, o Terraform não percebe e não reinicia a aplicação na sessão seguinte.

### 7. Testar as regras com a estação simulada
O simulador grava direto no Kinesis raw. Os limiares são variáveis do Terraform; para o teste, use valores baixos:

```powershell
terraform apply -var flink_session=true -var pressure_window_minutes=15 -var pressure_drop_hpa=0.5 -var silence_minutes=3
cd ..
.\scripts\simulate-device.ps1 -Minutes 25 -DropPerMinute 0.1 -TempDiff 6          # queda de pressão e sensores divergentes
.\scripts\simulate-device.ps1 -Minutes 2                                          # para de publicar: alerta de silêncio em ~3 min
.\scripts\simulate-device.ps1 -Minutes 15 -LateEvery 3 -LateSeconds 20 -VeryLateEvery 5 -VeryLateSeconds 400   # atraso e desordem
.\scripts\read-kinesis.ps1 -Stream estacao-alertas-lab -From TRIM_HORIZON         # alertas emitidos pelo Flink
```
Para reprocessar a partir de um instante:

```powershell
terraform apply -var flink_session=true -var flink_start_position=AT_TIMESTAMP -var flink_start_timestamp=2026-12-29T16:45:00.000Z
```

### 8. Custo e limpeza
```powershell
.\scripts\project-cost.ps1 -Start 2026-12-01   # Cost Explorer pela tag Project e situação do Budget
cd infra
terraform destroy                              # remove tudo (para voltar, gere novos certificados e regrave as placas)
```

O [guia passo a passo](docs/GUIA_PASSO_A_PASSO.md) explica cada recurso e cada decisão, na ordem em que o projeto foi construído.

---

## Custo

| Situação | Custo aproximado (us-east-1) |
|---|---|
| Ambiente pausado (Flink parado, estações publicando) | ~US$ 0,37/dia, ~US$ 11/mês; quase tudo é o stream raw de 1 shard |
| Sessão de Flink | ~US$ 0,25/h: 1 KPU do job, 1 KPU de orquestração e o stream de alertas |
| Flink esquecido ligado | ~US$ 5,50/dia |
| Toda a construção desta POC | ~US$ 1,60 |

Decisões que mais pesaram no custo:
- **Kinesis provisionado** com 1 shard, em vez de on-demand: o on-demand cobra por hora de stream mesmo sem tráfego, cerca de US$ 29/mês.
- **Stream de alertas** existindo só durante a sessão.
- **Agregados direto no S3**, sem um segundo stream.
- **AWS Budget** filtrado pela tag `Project`.

---

## Resultados medidos

| Medida | Valor |
|---|---|
| IoT Core → Kinesis | ~50 ms |
| Kinesis → DynamoDB (Lambda) | 0,4 a 1 s |
| Evento → agregado de 5 min no S3 (Flink) | 5,5 a 7 min (janela + watermark de 30 s + checkpoint) |
| Throttling de leitura no shard com 4 leitores | ~2.700 recusas/10 min com o conector 5.0.0; **0** com o 5.1.0 e `empty-records-fetch-interval = 2 s` |

**Atraso e desordem.** Uma leitura a cada três chegou 20 s atrasada e foi aceita, porque a janela dela ainda estava aberta. Uma a cada cinco chegou 400 s atrasada e foi descartada, porque a janela dela já tinha fechado. O `n` de cada janela no Flink bateu exatamente com o previsto (14, 20 e 19).

**Reprocessamento com `AT_TIMESTAMP`.** O replay deu os mesmos números da primeira execução, mas duplicou as linhas no destino. O sink de arquivos só acrescenta, então o exatamente-uma-vez vale dentro de uma execução, não entre execuções.

---

## Principais aprendizados

1. **O watermark descarta pela janela fechada, não pelo tamanho do atraso.** Uma leitura bem atrasada entra se a janela dela ainda está aberta.
2. **O watermark é calculado por shard, não por chave.** Uma estação com relógio atrasado chega "tarde" em relação às outras.
3. **Ausência não é evento.** Sem eventos, o watermark congela. O silêncio só se detecta com timer de tempo de processamento, e esse timer não reprocessa o passado.
4. **O replay é determinístico, o destino não.** Para reprocessar sem duplicar, o destino precisa ser idempotente (por exemplo, Iceberg com `MERGE`).
5. **Os leitores de um shard dividem o limite de 5 `GetRecords`/s.** Acompanhe `ReadProvisionedThroughputExceeded` e `IteratorAge`.
6. **Idempotência é o que torna seguro o "pelo menos uma vez".** A mesma técnica de escrita condicional resolveu o estado atual e o cooldown dos alertas.
7. **O modo de capacidade do Kinesis é decisão de custo, não só de escala.**

A lista completa, a revisão pelos seis pilares do Well-Architected e o custo detalhado estão em [docs/FECHAMENTO.md](docs/FECHAMENTO.md).

---

## Limitações conhecidas e próximos passos

- **O Flink usa o campo `device` do payload.** A política IoT garante o tópico, não o conteúdo. A correção é sobrescrever o campo na regra IoT com `topic(2) AS device`.
- **Sem snapshots do Flink:** cada reinício zera janelas e timers.
- **Reprocessar duplica os agregados no S3.** Próximo passo: Apache Iceberg com `MERGE` e compactação.
- **Alertas só durante as sessões de Flink.** O projeto é um laboratório, não monitoramento 24/7.
- **Sem alarmes nem dashboard.** As recomendações estão no fechamento.
- **O firmware descarta leituras quando fica sem Wi-Fi.** Falta um buffer local com reenvio.

---

## Licença

[MIT](LICENSE)
