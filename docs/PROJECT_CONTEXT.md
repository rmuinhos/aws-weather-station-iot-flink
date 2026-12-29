# Estação Meteorológica IoT — Piloto de Stream Processing na AWS

> Documento de contexto para execução do projeto. Serve como fonte única de verdade para decisões, escopo, arquitetura e critérios de aceite. Atualize ao longo da execução.

## 1. Objetivo

Aprender e praticar **processamento de dados em streaming na AWS** de ponta a ponta, usando um caso real e barato: uma estação meteorológica baseada em ESP32.

**Objetivos de aprendizado (o que realmente importa):**

- Ingestão IoT segura (MQTT, certificados X.509, políticas de menor privilégio)
- Streaming com Kinesis Data Streams (partição, retenção, reprocessamento)
- Processamento com **Amazon Managed Service for Apache Flink** (janelas, estado, tempo de evento vs. tempo de processamento, watermarks)
- Entrega em data lake (S3 + Glue Data Catalog + Athena; Iceberg como fase opcional)
- Alertas (SNS), estado atual (DynamoDB) e observabilidade (CloudWatch)
- Controle de custos e IaC aplicados a um pipeline de streaming

**Não é objetivo:** testar escala real com o sensor (um sensor gera poucas mensagens/s). A escala é testada com um **simulador**.

## 2. Público e nível
- Quem já trabalha com dados na AWS e quer aprofundar **streaming**. O projeto não ensina o básico de AWS; documentação e código assumem esse nível.
- Idioma da documentação e dos comentários: português (nomes de recursos e código em inglês).

## 3. Escopo

### Dentro do escopo
- Firmware do ESP32 lendo BMP180 e DHT11 e publicando telemetria via MQTT/TLS
- Pipeline AWS: IoT Core → Kinesis → Flink → destinos
- Alerta de **tendência de pressão** (indício de frente fria)
- Regra de **qualidade de dados** (divergência entre os dois sensores de temperatura)
- Detecção de **dispositivo silencioso** (ausência de dados)
- Simulador de carga em Python
- Dashboard (Grafana ou QuickSight, a decidir)
- IaC (CDK ou Terraform, a decidir)

### Fora do escopo (projetos separados)
- **App de controle de torra do Buenavista Café** (ESP32 + termopar, BLE/Wi-Fi). Reaproveitará o pipeline depois que o piloto estiver estável.
- Laboratório on-prem (Mosquitto + Redpanda + Flink). Opcional, depois do piloto. O Mosquitto pode ser conectado ao IoT Core por *bridge*.

## 4. Inventário de hardware

| Item | Situação | Observação |
|---|---|---|
| ESP32 | Já possui | Wi-Fi + MQTT com TLS |
| BMP180 | Já possui | Pressão + temperatura, I2C, endereço 0x77, 3,3 V |
| DHT11 | Já possui | Umidade + temperatura, 1 fio, precisão baixa (±2 °C, ±5% UR), mínimo 1 s entre leituras |
| BME280 | Opcional (upgrade) | Substitui os dois sensores; não confundir com BMP280 (sem umidade) |
| Sensores extras | Opcional | Chuva, vento, luminosidade |

**Ligação:**

| Sensor | Pino | ESP32 |
|---|---|---|
| BMP180 | VCC / GND | 3V3 / GND |
| BMP180 | SDA / SCL | GPIO 21 / GPIO 22 |
| DHT11 | VCC / GND | 3V3 / GND |
| DHT11 | DATA | GPIO 4 (pull-up de 10 kΩ se for o componente de 4 pinos) |

**Cuidados de medição:**
- Afastar os sensores do ESP32 (10–15 cm de cabo), porque o aquecimento da placa enviesa temperatura e umidade.
- Abrigar o conjunto da chuva e do sol direto se for ao ar livre.
- Bibliotecas: `Adafruit BMP085 Library` (suporta BMP180) e `DHT sensor library` (Adafruit).

## 5. Arquitetura-alvo

```
ESP32 --MQTT/TLS (X.509)--> AWS IoT Core
                                |  (regra SQL)
                                v
                       Kinesis Data Streams  [estacao-telemetria-raw]
                                |
        +-----------------------+-------------------------+
        |                       |                         |
   Lambda (estado)       Managed Flink              Firehose
        |                (janelas, tendência,         (S3, Parquet;
   DynamoDB                qualidade, silêncio)        Iceberg opcional)
   (estado atual)               |                         |
                       +--------+--------+           Glue Data Catalog
                       |                 |                |
              Kinesis [agregados]   Kinesis [alertas]   Athena
                       |                 |                |
                  Firehose → S3     Lambda → SNS      Grafana /
                                                      QuickSight
```

**Observabilidade transversal:** CloudWatch (métricas, logs, alarmes), com alarme de "sem mensagens".

### Decisões de desenho já tomadas
- Streaming com **Kinesis Data Streams em modo provisioned, 1 shard por stream** (revisto na Fase 2: o on-demand cobra ~US$ 0,04/h por stream mesmo ocioso, ~US$ 29/mês, contra ~US$ 0,015/h por shard). On-demand fica para comparação na Fase 5; MSK como estudo comparativo futuro.
- Processamento com **Managed Service for Apache Flink**. Lambda é usada só para tarefas simples (estado atual e alertas).
- Um **certificado por dispositivo** e política IoT restrita ao próprio tópico.
- **Tempo de evento** (timestamp do dispositivo via NTP) é a base das janelas, e não o tempo de chegada.

## 6. Contrato de dados

### Tópico MQTT
`estacao/{device_id}/telemetria`

### Payload (JSON)

```json
{
  "device": "estacao-01",
  "ts": 1765900000,
  "seq": 1234,
  "pressure_hpa": 927.4,
  "temp_bmp": 24.3,
  "temp_dht": 25.0,
  "humidity": 58
}
```

| Campo | Tipo | Descrição |
|---|---|---|
| `device` | string | Identificador do dispositivo (igual ao nome do *thing*) |
| `ts` | int | Epoch em segundos, vindo do relógio do ESP32 sincronizado por NTP |
| `seq` | int | Contador incremental, para detectar perdas, duplicatas e desordem |
| `pressure_hpa` | float | Pressão atmosférica do BMP180 |
| `temp_bmp` | float | Temperatura do BMP180 (°C) |
| `temp_dht` | float | Temperatura do DHT11 (°C) |
| `humidity` | float | Umidade relativa do DHT11 (%) |

**Frequência de envio:** a cada 5–10 s. Valores inválidos (NaN, falha de leitura) não são enviados como zero; o campo é omitido ou o evento é marcado com flag de erro.

**Regra de enriquecimento no IoT Core:** adicionar `timestamp()` como `ingest_ts` para medir latência de ingestão.

## 7. Regras de processamento (Flink)

| Regra | Descrição | Saída |
|---|---|---|
| Agregação tumbling | Média, mínimo e máximo por 5 min | stream `agregados` |
| Tendência de pressão | Queda maior que ~3 hPa em janela deslizante de 3 h | stream `alertas` → SNS |
| Qualidade de dados | `abs(temp_bmp - temp_dht) > 4 °C` marca o evento como suspeito | flag no evento / `alertas` |
| Dispositivo silencioso | Sem eventos por mais de N minutos | `alertas` + alarme CloudWatch |
| Deduplicação | Descartar `(device, seq)` repetido | evento limpo |
| Tolerância a atraso | Watermark com *allowed lateness* de alguns minutos, porque o ESP32 perde Wi-Fi | — |

> Os limiares acima são pontos de partida e devem ser calibrados com dados reais.

## 8. Fases de execução

Cada fase termina com um critério de aceite verificável.

### Fase 0 — Preparação
- [x] Definir região AWS, conta e convenção de nomes e tags
- [x] Definir IaC (CDK ou Terraform) e estrutura do repositório
- [x] **Configurar AWS Budgets com alarme** antes de criar qualquer recurso
- **Aceite:** conta pronta, alarme de custo ativo, repositório criado.

### Fase 1 — Firmware e ingestão
- [x] Ler BMP180 e DHT11 no ESP32 e imprimir no serial
- [x] Sincronizar NTP, montar o payload e publicar no IoT Core com TLS
- [x] Criar *thing*, certificado e política de menor privilégio
- **Aceite:** mensagens visíveis no cliente de teste MQTT do console, com `ts` e `seq` corretos.

### Fase 2 — Streaming básico
- [x] Regra IoT → Kinesis Data Streams
- [x] Lambda consumindo o stream e gravando o último estado no DynamoDB
- **Aceite:** item do DynamoDB atualizado a cada nova leitura; métricas de Kinesis visíveis.

### Fase 3 — Data lake
- [x] Firehose → S3 (Parquet, partições Hive `dt=` pela **data do evento** (`ts`, UTC), via particionamento dinâmico)
- [x] Glue Data Catalog (partition projection, sem crawler) + consulta no Athena
- [ ] Evolução para Iceberg: ver Fase 3b
- **Aceite:** consulta no Athena retornando as leituras das últimas horas.

### Fase 3b — Evolução para Apache Iceberg (objetivo de aprendizado)
Depois que a Fase 3 (Parquet + Hive) estiver estável, migrar a camada de dados para Iceberg e comparar.
- [ ] Criar tabela Iceberg no Glue (`telemetria` em formato Iceberg, partição `day(event_time)` via *hidden partitioning*)
- [ ] Firehose entregando direto na tabela Iceberg (destino "Apache Iceberg Tables")
- [ ] Backfill do histórico Parquet para a tabela Iceberg com `INSERT INTO ... SELECT` no Athena
- [ ] Explorar: transações ACID, `MERGE` para deduplicar `(device, seq)`, *time travel* (`FOR TIMESTAMP AS OF`), evolução de schema e de partição
- [ ] Compactação dos arquivos pequenos: `OPTIMIZE ... REWRITE DATA` no Athena e/ou *table optimizer* do Glue (custo em DPU)
- [ ] Manutenção: expiração de snapshots e remoção de arquivos órfãos (`VACUUM`)
- [ ] Comparar com a Fase 3: número/tamanho de arquivos, bytes lidos por consulta, esforço operacional
- [ ] Avaliar o Flink (Fase 4) gravando agregados na mesma tabela Iceberg
- **Aceite:** consultas da Fase 3 rodando sobre a tabela Iceberg, com compactação e *time travel* demonstrados.

### Fase 4 — Processamento com Flink
- [x] Aplicação Flink (PyFlink/Flink SQL) lendo o Kinesis
- [x] Saídas com custo controlado: agregados direto no S3 (filesystem sink) e stream `alertas` só durante as sessões (`flink_session`)
- [x] Janelas tumbling e OVER (deslizante de 3 h), deduplicação, regras de qualidade (Passo 7a; estação silenciosa no 7b)
- [x] Saídas: agregados no S3 e stream `alertas`; Lambda (cooldown) → SNS → e-mail
- **Aceite:** alerta recebido (e-mail ou Telegram) ao simular queda de pressão. ✅ 2026-12-29: e-mails de `queda_pressao` e `temp_divergente` recebidos com a estação simulada.
- [x] Passo 7b: estação silenciosa (API DataStream, timers de tempo de processamento), com alerta de retomada
- [x] Passo 8: throttling resolvido (conector 5.1.0, pausa de 2 s), atraso/desordem e reprocessamento com AT_TIMESTAMP testados. Snapshots não implementados.

### Fase 5 — Escala e resiliência
- [ ] ~~Simulador Python publicando milhares de mensagens/s~~ fora do escopo da POC (decisão de 2026-12-29: lições de volume custam mais e pesam menos; throttling por shard já observado no Passo 7b)
- [x] Reprocessamento por timestamp e falha de dispositivo (Passos 7b e 8); backpressure fora do escopo
- [x] Simular dados atrasados e fora de ordem (Passo 8)
- **Aceite:** pipeline estável sob carga, com métricas de atraso do iterator documentadas.

### Fase 6 — Observabilidade e dashboard
- [ ] ~~Dashboard (Grafana ou QuickSight)~~ fora do escopo da POC
- [ ] ~~Alarmes~~ fora do escopo da POC (recomendações em FECHAMENTO.md, excelência operacional)
- **Aceite:** painel com leituras em tempo quase real e alarmes testados.

### Fase 7 — Fechamento
- [x] Revisão pelos pilares do Well-Architected: [FECHAMENTO.md](FECHAMENTO.md), seção 3
- [x] Documentar aprendizados e custo real: [FECHAMENTO.md](FECHAMENTO.md), seções 2 e 4
- [x] **Destruir os recursos caros** (Flink) ou deixá-los desligados: Flink parado (READY) desde 2026-12-29 18:06 UTC; stream de alertas destruído
- **Aceite:** README final, custos registrados, ambiente limpo ou pausado.

## 9. Segurança

- Um certificado X.509 por dispositivo; nunca embutir chaves AWS no firmware.
- Política IoT: permitir apenas `iot:Connect` com o próprio client ID e `iot:Publish` no tópico `estacao/${iot:Connection.Thing.ThingName}/telemetria`.
- Papéis IAM por serviço, com menor privilégio (regra IoT, Lambda, Flink, Firehose).
- Criptografia em repouso (S3, Kinesis, DynamoDB) com chaves gerenciadas.
- Segredos e certificados fora do repositório (`.gitignore`; usar Secrets Manager quando aplicável).

## 10. Custos e guardrails

- **Managed Flink cobra por KPU-hora mesmo ocioso**: ligar só durante as sessões de estudo e parar/destruir depois.
- Kinesis provisioned (1 shard) com retenção padrão (24 h) enquanto não houver necessidade de mais. Entre sessões longas sem uso, o stream pode ser destruído (`terraform destroy -target`).
- IoT Core e Lambda têm custo muito baixo neste volume.
- Alarme do AWS Budgets e revisão do Cost Explorer ao final de cada fase.
- Tags obrigatórias em todos os recursos: `Project=estacao-iot`, `Owner=<voce>`, `Environment=lab`, `ManagedBy=terraform` (via `default_tags`). A tag `Project` precisa estar ativa como *cost allocation tag* para o Budget filtrar por ela.

## 11. Convenções

- Nomes: `estacao-<recurso>-<env>` (ex.: `estacao-telemetria-raw-lab`).
- Estrutura sugerida do repositório:

```
estacao-iot/
├── firmware/        # ESP32 (Arduino/PlatformIO ou MicroPython)
├── infra/           # IaC (CDK ou Terraform)
├── flink/           # aplicação de streaming
├── lambdas/         # estado atual e alertas
├── simulator/       # gerador de carga em Python
├── sql/             # DDL Athena/Glue e consultas
└── docs/            # este documento e diagramas
```

- Commits pequenos por fase; cada fase fecha com um *tag* ou *release* interno.

## 12. Riscos e pontos de atenção

| Risco | Mitigação |
|---|---|
| Custo do Flink esquecido ligado | Budget com alarme; destruir ao fim de cada sessão |
| Medições ruins do DHT11 | Tratar como dado imperfeito (serve à regra de qualidade); considerar BME280/DHT22 |
| Aquecimento do ESP32 enviesando temperatura | Cabo longo e sensor afastado |
| Perda de Wi-Fi e dados fora de ordem | `ts` por NTP, `seq`, watermark e *allowed lateness* |
| Arquivos pequenos no S3 | Buffer do Firehose (tamanho/tempo) e compactação posterior |
| Vazamento de credenciais | Certificado por dispositivo, nada em código, `.gitignore` |

## 13. Decisões em aberto

- [x] Região AWS: us-east-1
- [x] IaC: Terraform, estado local (POC)
- [x] Linguagem do Flink: Python (PyFlink, Flink SQL), Managed Flink 1.20, desenvolvimento direto na AWS
- [x] Dashboard: fora do escopo da POC
- [x] Canal de alertas: e-mail via SNS (Telegram pode entrar depois como segunda assinatura)
- [x] Firmware: Arduino (IDE 1.8, core ESP32 3.3.7)
- [x] Iceberg: Fase 3 com Parquet + Hive (partição pela data do evento); Iceberg como Fase 3b

## 14. Definição de pronto (Definition of Done)

- Pipeline funcionando de ponta a ponta com o ESP32 real
- ~~Simulador validando comportamento sob carga~~ fora do escopo; simulador validando atraso, desordem e reprocessamento
- Alertas de tendência de pressão, qualidade e silêncio testados
- Dados consultáveis no Athena e estado atual no DynamoDB
- Custos medidos e ambiente caro desligado
- Documentação e aprendizados registrados

## 15. Próximos projetos relacionados

- **App de controle de torra** (Buenavista Café): reutilizar IoT Core + Kinesis com termopar (MAX31855/MAX31856), modo *local-first* via BLE e sincronização para a nuvem.
- **Laboratório on-prem**: Mosquitto + Redpanda + Flink, com *bridge* MQTT para o IoT Core.
