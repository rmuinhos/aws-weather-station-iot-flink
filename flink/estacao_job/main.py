"""Job PyFlink da estacao.

Passo 6:  telemetria raw -> agregados de 5 min no S3.
Passo 7a: regras de alerta (queda de pressao, sensores divergentes) -> Kinesis alertas.
Passo 7b: estacao silenciosa (API DataStream, timer de tempo de processamento) -> Kinesis alertas.

Grafo (um unico job; o planner reaproveita a parte comum):

  Kinesis raw --(tempo de evento = ts, watermark)--> leituras_unicas (dedup por janela, flag suspeita)
              --> agregados (tumbling 5 min) --+--> S3 agregados/5min/dt=...            [INSERT 1]
                                               +--> alerta temp_divergente  --> Kinesis [INSERT 2]
                                               +--> OVER (janela de N min) --> alerta queda_pressao --> Kinesis [INSERT 3]
              --> DataStream key_by(device) --> KeyedProcessFunction (timer) --> estacao_silenciosa/retomou --> Kinesis [INSERT 4]

No Managed Flink, este main() so DEFINE o grafo e termina; o Flink executa o job.
A configuracao vem dos "runtime properties" (Terraform: environment_properties),
gravados pelo servico em /etc/flink/application_properties.json.
"""

import json
import logging
import math

from pyflink.common import Row
from pyflink.common.typeinfo import Types
from pyflink.datastream import KeyedProcessFunction, RuntimeContext, StreamExecutionEnvironment
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

PROPERTIES_FILE = "/etc/flink/application_properties.json"

# Tipo das linhas emitidas pela regra de silencio (mesmas colunas da tabela alertas,
# com o instante em epoch ms; o SQL converte para TIMESTAMP).
ALERTA_TYPE = Types.ROW_NAMED(
    ["tipo", "device", "event_ms", "valor", "limiar", "detalhe"],
    [Types.STRING(), Types.STRING(), Types.LONG(), Types.DOUBLE(), Types.DOUBLE(), Types.STRING()],
)


class DetectaSilencio(KeyedProcessFunction):
    """Uma instancia logica por estacao (key_by device), com estado e timer proprios.

    Por que TEMPO DE PROCESSAMENTO: um timer de tempo de evento so dispara quando o watermark
    avanca, e o watermark so avanca quando chegam eventos. Se todas as estacoes param, o watermark
    congela e nenhum timer de evento dispara: justamente o caso que queremos detectar.
    O relogio da maquina (processamento) avanca sozinho.

    Limitacao: uma estacao que nunca enviou nada desde o inicio do job nao tem estado,
    entao nao gera alerta (o job nao sabe que ela existe).
    """

    def __init__(self, silence_minutes):
        self.silence_minutes = silence_minutes
        self.silence_ms = silence_minutes * 60 * 1000

    def open(self, runtime_context: RuntimeContext):
        # Estado por chave: o Flink guarda (e inclui no checkpoint) um valor por estacao.
        self.last_ts = runtime_context.get_state(ValueStateDescriptor("ultimo_ts", Types.LONG()))
        self.timer = runtime_context.get_state(ValueStateDescriptor("timer", Types.LONG()))
        self.silent = runtime_context.get_state(ValueStateDescriptor("silenciosa", Types.BOOLEAN()))

    def process_element(self, value, ctx):
        device, ts = value[0], value[1]
        now = ctx.timer_service().current_processing_time()

        if self.silent.value():
            parada_min = (now - self.last_ts.value() * 1000) / 60000
            yield Row("estacao_retomou", device, now, round(parada_min, 1), float(self.silence_minutes),
                      f"voltou a enviar apos ~{parada_min:.0f} min sem dados")
            self.silent.update(False)

        # Reinicia a contagem: apaga o timer anterior e agenda um novo para agora + N min.
        old = self.timer.value()
        if old is not None:
            ctx.timer_service().delete_processing_time_timer(old)
        new = now + self.silence_ms
        ctx.timer_service().register_processing_time_timer(new)
        self.timer.update(new)

        last = self.last_ts.value()
        if last is None or ts > last:
            self.last_ts.update(ts)

    def on_timer(self, timestamp, ctx):
        if timestamp != self.timer.value():
            return  # timer antigo (ja substituido)
        device = ctx.get_current_key()
        last = self.last_ts.value()
        sem_dados_min = (timestamp - last * 1000) / 60000
        yield Row("estacao_silenciosa", device, timestamp, round(sem_dados_min, 1), float(self.silence_minutes),
                  f"sem leituras ha {sem_dados_min:.0f} min (ultimo ts={last})")
        self.silent.update(True)
        self.timer.clear()  # um alerta por periodo de silencio; o proximo evento rearma


def load_properties(group_id):
    with open(PROPERTIES_FILE) as f:
        for group in json.load(f):
            if group["PropertyGroupId"] == group_id:
                return group["PropertyMap"]
    raise KeyError(f"grupo de propriedades '{group_id}' nao encontrado")


def main():
    p = load_properties("estacao")
    logging.info("propriedades: %s", p)

    watermark_s = int(p["watermark_seconds"])
    temp_diff = float(p["temp_diff_c"])
    temp_min_count = int(p["temp_diff_min_count"])
    press_window_min = int(p["pressure_window_minutes"])
    press_drop = float(p["pressure_drop_hpa"])
    # So alerta se a janela OVER tiver ~80% das janelas de 5 min esperadas
    # (evita "queda" falsa logo apos o job iniciar, com pouco historico).
    press_min_windows = max(2, math.floor(press_window_min / 5 * 0.8))
    press_interval = f"{press_window_min // 60}:{press_window_min % 60:02d}"  # 180 -> '3:00', 15 -> '0:15'

    silence_minutes = int(p["silence_minutes"])

    # Passo 8: posicao inicial (reprocessamento) e pausa entre leituras vazias (throttling).
    init_pos = p.get("source_init_position", "LATEST")
    init_ts = p.get("source_init_timestamp", "")
    source_opts = f"""
            'source.init.position' = '{init_pos}',
            'source.reader.empty-records-fetch-interval' = '{p.get("empty_fetch_interval", "2 s")}',"""
    if init_pos == "AT_TIMESTAMP":
        if not init_ts:
            raise ValueError("source_init_position=AT_TIMESTAMP exige source_init_timestamp")
        source_opts += f"\n            'source.init.timestamp' = '{init_ts}',"
    logging.info("fonte: %s", source_opts)

    # StreamTableEnvironment (e nao TableEnvironment): permite converter tabela <-> DataStream.
    env = StreamExecutionEnvironment.get_execution_environment()
    t_env = StreamTableEnvironment.create(env, environment_settings=EnvironmentSettings.in_streaming_mode())
    conf = t_env.get_config()
    conf.set("pipeline.name", "estacao-agregados-alertas")
    conf.set("table.local-time-zone", "UTC")

    # ------------------------------------------------------------------
    # Fonte: stream raw. event_time = ts do ESP32 (tempo de evento).
    # WATERMARK: "eventos chegam ate N s fora de ordem". A janela [10:00, 10:05)
    # fecha quando chega um evento com event_time > 10:05 + N s.
    # ------------------------------------------------------------------
    t_env.execute_sql(f"""
        CREATE TABLE telemetria_raw (
            device        STRING,
            ts            BIGINT,
            seq           BIGINT,
            pressure_hpa  DOUBLE,
            temp_bmp      DOUBLE,
            temp_dht      DOUBLE,
            humidity      DOUBLE,
            ingest_ts     BIGINT,
            event_time AS TO_TIMESTAMP_LTZ(ts, 0),
            WATERMARK FOR event_time AS event_time - INTERVAL '{watermark_s}' SECOND
        ) WITH (
            'connector'            = 'kinesis',
            'stream.arn'           = '{p["raw_stream_arn"]}',
            'aws.region'           = '{p["aws_region"]}',
            {source_opts}
            'format'               = 'json',
            'json.ignore-parse-errors' = 'true'
        )
    """)

    # ------------------------------------------------------------------
    # Destino 1: agregados no S3 (JSON por dt). Arquivos confirmados no checkpoint.
    # ------------------------------------------------------------------
    t_env.execute_sql(f"""
        CREATE TABLE agregados_5min (
            device        STRING,
            window_start  TIMESTAMP(3),
            window_end    TIMESTAMP(3),
            n             BIGINT,
            duplicatas    BIGINT,
            perdas        BIGINT,
            seq_min       BIGINT,
            seq_max       BIGINT,
            suspeitas     BIGINT,
            p_media       DOUBLE,
            p_min         DOUBLE,
            p_max         DOUBLE,
            tb_media      DOUBLE,
            td_media      DOUBLE,
            u_media       DOUBLE,
            dt            STRING
        ) PARTITIONED BY (dt) WITH (
            'connector' = 'filesystem',
            'path'      = '{p["agregados_path"]}',
            'format'    = 'json',
            'sink.partition-commit.policy.kind' = 'success-file'
        )
    """)

    # ------------------------------------------------------------------
    # Destino 2: stream de alertas. PARTITIONED BY (device) = partition key do Kinesis,
    # entao os alertas de cada estacao ficam em ordem no shard.
    # ------------------------------------------------------------------
    t_env.execute_sql(f"""
        CREATE TABLE alertas (
            tipo        STRING,
            device      STRING,
            event_time  TIMESTAMP(3),
            valor       DOUBLE,
            limiar      DOUBLE,
            detalhe     STRING
        ) PARTITIONED BY (device) WITH (
            'connector'  = 'kinesis',
            'stream.arn' = '{p["alertas_stream_arn"]}',
            'aws.region' = '{p["aws_region"]}',
            'format'     = 'json',
            'json.timestamp-format.standard' = 'ISO-8601'
        )
    """)

    # ------------------------------------------------------------------
    # Etapa 1 - dedup: uma linha por (janela, device, seq). Uma duplicata e a MESMA mensagem
    # (mesmo ts), entao cai na mesma janela: dedup exata e estado liberado ao fechar a janela.
    # suspeita = leitura com sensores de temperatura divergentes (regra de qualidade).
    # ------------------------------------------------------------------
    t_env.execute_sql(f"""
        CREATE TEMPORARY VIEW leituras_unicas AS
        SELECT
            device, seq,
            MAX(pressure_hpa) AS pressure_hpa,
            MAX(temp_bmp)     AS temp_bmp,
            MAX(temp_dht)     AS temp_dht,
            MAX(humidity)     AS humidity,
            COUNT(*)          AS copias,
            MAX(CASE WHEN ABS(temp_bmp - temp_dht) > {temp_diff} THEN 1 ELSE 0 END) AS suspeita,
            window_time       AS t
        FROM TABLE(TUMBLE(TABLE telemetria_raw, DESCRIPTOR(event_time), INTERVAL '5' MINUTES))
        GROUP BY window_start, window_end, window_time, device, seq
    """)

    # ------------------------------------------------------------------
    # Etapa 2 - agregados de 5 min (janela em cascata sobre o window_time da etapa 1).
    # t (window_time) continua sendo atributo de tempo de evento: a etapa 3 usa.
    # ------------------------------------------------------------------
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW agregados AS
        SELECT
            device,
            window_start,
            window_end,
            window_time                           AS t,
            COUNT(*)                              AS n,
            SUM(copias) - COUNT(*)                AS duplicatas,
            MAX(seq) - MIN(seq) + 1 - COUNT(*)    AS perdas,
            MIN(seq)                              AS seq_min,
            MAX(seq)                              AS seq_max,
            CAST(SUM(suspeita) AS BIGINT)         AS suspeitas,
            ROUND(AVG(pressure_hpa), 2)           AS p_media,
            MIN(pressure_hpa)                     AS p_min,
            MAX(pressure_hpa)                     AS p_max,
            ROUND(AVG(temp_bmp), 2)               AS tb_media,
            ROUND(AVG(temp_dht), 2)               AS td_media,
            ROUND(AVG(humidity), 1)               AS u_media
        FROM TABLE(TUMBLE(TABLE leituras_unicas, DESCRIPTOR(t), INTERVAL '5' MINUTES))
        GROUP BY window_start, window_end, window_time, device
    """)

    # ------------------------------------------------------------------
    # Etapa 3 - tendencia de pressao: janela OVER por estacao, ordenada por tempo de evento.
    # Para cada agregado de 5 min, olha os agregados dos ultimos N min (RANGE) e compara
    # o MAXIMO da janela com a media atual. Diferente das janelas TUMBLE/HOP, a OVER emite
    # uma linha por linha de entrada (aqui, a cada 5 min por estacao).
    # ------------------------------------------------------------------
    t_env.execute_sql(f"""
        CREATE TEMPORARY VIEW tendencia_pressao AS
        SELECT
            device, window_end, p_media,
            MAX(p_media) OVER w  AS p_max_janela,
            COUNT(*)     OVER w  AS janelas
        FROM agregados
        WHERE p_media IS NOT NULL
        WINDOW w AS (
            PARTITION BY device
            ORDER BY t
            -- HOUR TO MINUTE ('3:00'): INTERVAL 'N' MINUTE tem precisao MINUTE(2) (max. 99) e o planner
            -- do Flink nao aceita precisao maior; em horas:minutos cabe ate 99 h.
            RANGE BETWEEN INTERVAL '{press_interval}' HOUR TO MINUTE PRECEDING AND CURRENT ROW
        )
    """)

    # ------------------------------------------------------------------
    # Um STATEMENT SET junta os INSERTs num unico job (um grafo, uma leitura do stream).
    # Sem ele, cada execute_sql(INSERT ...) criaria um job separado.
    # ------------------------------------------------------------------
    stmt = t_env.create_statement_set()

    stmt.add_insert_sql("""
        INSERT INTO agregados_5min
        SELECT device, window_start, window_end, n, duplicatas, perdas, seq_min, seq_max, suspeitas,
               p_media, p_min, p_max, tb_media, td_media, u_media,
               DATE_FORMAT(window_start, 'yyyy-MM-dd') AS dt
        FROM agregados
    """)

    stmt.add_insert_sql(f"""
        INSERT INTO alertas
        SELECT 'temp_divergente', device, window_end,
               CAST(suspeitas AS DOUBLE), CAST({temp_min_count} AS DOUBLE),
               CONCAT(CAST(suspeitas AS STRING), ' de ', CAST(n AS STRING),
                      ' leituras com |temp_bmp - temp_dht| > {temp_diff} C; medias bmp=',
                      CAST(tb_media AS STRING), ' dht=', CAST(td_media AS STRING))
        FROM agregados
        WHERE suspeitas >= {temp_min_count}
    """)

    stmt.add_insert_sql(f"""
        INSERT INTO alertas
        SELECT 'queda_pressao', device, window_end,
               ROUND(p_max_janela - p_media, 2), CAST({press_drop} AS DOUBLE),
               CONCAT('pressao caiu de ', CAST(p_max_janela AS STRING), ' para ', CAST(p_media AS STRING),
                      ' hPa em ate {press_window_min} min (', CAST(janelas AS STRING), ' janelas de 5 min)')
        FROM tendencia_pressao
        WHERE p_max_janela - p_media > {press_drop}
          AND janelas >= {press_min_windows}
    """)

    # ------------------------------------------------------------------
    # Regra de silencio (Passo 7b): Table -> DataStream -> KeyedProcessFunction -> Table.
    # O DataStream vem de uma consulta sobre a mesma tabela fonte; o planner cria uma segunda
    # leitura do shard para este ramo (observe ReadProvisionedThroughputExceeded no Kinesis).
    # ------------------------------------------------------------------
    leituras = t_env.to_data_stream(t_env.sql_query(
        "SELECT device, ts FROM telemetria_raw WHERE device IS NOT NULL AND ts IS NOT NULL"))
    silencio = (
        leituras
        .key_by(lambda r: r[0], key_type=Types.STRING())
        .process(DetectaSilencio(silence_minutes), output_type=ALERTA_TYPE)
    )
    t_env.create_temporary_view("alertas_silencio", t_env.from_data_stream(silencio))

    stmt.add_insert_sql("""
        INSERT INTO alertas
        SELECT tipo, device, CAST(TO_TIMESTAMP_LTZ(event_ms, 3) AS TIMESTAMP(3)), valor, limiar, detalhe
        FROM alertas_silencio
    """)

    stmt.execute()


if __name__ == "__main__":
    main()
