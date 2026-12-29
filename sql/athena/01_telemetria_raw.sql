-- Consultas da Fase 3 sobre estacao_lab.telemetria_raw
-- Console Athena: workgroup "estacao-lab", banco "estacao_lab".
-- Sempre filtre por dt: com partition projection o Athena so le as pastas dos dias pedidos,
-- e o custo e por byte lido (US$ 5/TB).

-- 1. Aceite da Fase 3: leituras das ultimas horas
SELECT device,
       from_unixtime(ts)                         AS evento_utc,
       seq, pressure_hpa, temp_bmp, temp_dht, humidity,
       ingest_ts - ts * 1000                     AS latencia_ms
FROM telemetria_raw
WHERE dt >= date_format(current_date - INTERVAL '1' DAY, '%Y-%m-%d')
  AND from_unixtime(ts) > current_timestamp - INTERVAL '3' HOUR
ORDER BY ts DESC
LIMIT 50;

-- 2. Partition pruning: compare "Data scanned" desta consulta com a mesma sem o filtro de dt
SELECT dt, device, count(*) AS leituras
FROM telemetria_raw
WHERE dt = date_format(current_date, '%Y-%m-%d')
GROUP BY dt, device;

-- 3. Qualidade de dados: perdas e duplicatas pelo seq (o que o Flink fara em tempo real)
--    esperado = faixa de seq vista; recebido = mensagens distintas
SELECT device,
       min(seq) AS seq_min, max(seq) AS seq_max,
       max(seq) - min(seq) + 1        AS esperado,
       count(DISTINCT seq)            AS recebido,
       count(*) - count(DISTINCT seq) AS duplicatas
FROM telemetria_raw
WHERE dt = date_format(current_date, '%Y-%m-%d')
GROUP BY device;

-- 4. Regra de qualidade: divergencia entre os dois sensores de temperatura (> 4 graus C)
SELECT device, from_unixtime(ts) AS evento_utc, temp_bmp, temp_dht,
       abs(temp_bmp - temp_dht) AS diff
FROM telemetria_raw
WHERE dt = date_format(current_date, '%Y-%m-%d')
  AND abs(temp_bmp - temp_dht) > 4
ORDER BY ts DESC;

-- 5. Agregacao tumbling de 5 min em batch (a mesma regra que o Flink fara em streaming)
SELECT device,
       from_unixtime(ts - ts % 300) AS janela_inicio_utc,
       count(*)                     AS n,
       round(avg(pressure_hpa), 2)  AS p_media,
       min(pressure_hpa)            AS p_min,
       max(pressure_hpa)            AS p_max,
       round(avg(temp_bmp), 2)      AS t_media
FROM telemetria_raw
WHERE dt = date_format(current_date, '%Y-%m-%d')
GROUP BY device, ts - ts % 300
ORDER BY janela_inicio_utc DESC, device
LIMIT 24;

-- 6. Arquivos pequenos: quantos arquivos e de que tamanho estao por tras da tabela
--    ("$path" e "$file_size" sao colunas ocultas do Athena)
SELECT dt, count(DISTINCT "$path") AS arquivos,
       round(avg("$file_size") / 1024.0, 1) AS kb_medio
FROM telemetria_raw
WHERE dt >= date_format(current_date - INTERVAL '7' DAY, '%Y-%m-%d')
GROUP BY dt
ORDER BY dt DESC;
