"""Kinesis (telemetria raw) -> DynamoDB (ultimo estado de cada estacao).

Recebe lotes do event source mapping. Para cada registro, grava o estado da estacao
somente se a leitura for mais nova que a guardada (escrita condicional). Isso torna a
Lambda idempotente: retentativas do lote e registros fora de ordem nao fazem o estado
"voltar no tempo".
"""

import base64
import json
import logging
import os
import time
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

TABLE = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])

log = logging.getLogger()
log.setLevel(logging.INFO)

# Campos de medicao copiados do payload (contrato em docs/PROJECT_CONTEXT.md, secao 6).
MEASURES = ("pressure_hpa", "temp_bmp", "temp_dht", "humidity")


def handler(event, context):
    failures = []
    written = skipped = 0

    for record in event["Records"]:
        kin = record["kinesis"]
        try:
            # DynamoDB nao aceita float: Decimal preserva o valor decimal do JSON.
            msg = json.loads(base64.b64decode(kin["data"]), parse_float=Decimal)
            if not isinstance(msg.get("ts"), int) or not isinstance(msg.get("seq"), int):
                raise ValueError("ts/seq ausentes ou invalidos")
        except ValueError as e:
            # Registro malformado ("poison pill"): reprocessar nao resolve. Loga e segue.
            log.warning("descartado seq_kinesis=%s: %s", kin["sequenceNumber"], e)
            skipped += 1
            continue

        try:
            if put_state(kin, msg):
                written += 1
            else:
                skipped += 1
        except ClientError as e:
            # Erro transitorio (throttling etc.): devolve o registro para nova tentativa.
            # Com ReportBatchItemFailures, so ele e os seguintes do shard sao reenviados.
            log.error("falha seq_kinesis=%s: %s", kin["sequenceNumber"], e)
            failures.append({"itemIdentifier": kin["sequenceNumber"]})
            break  # preserva a ordem: nada depois do registro falho e confirmado

    log.info("lote=%d gravados=%d ignorados=%d falhas=%d",
             len(event["Records"]), written, skipped, len(failures))
    return {"batchItemFailures": failures}


def put_state(kin, msg):
    """Grava o estado; retorna False se a leitura for mais antiga que a guardada."""
    # O nome do thing vem da partition key (topic(2) na regra IoT), nao do payload.
    device = kin["partitionKey"]
    now_ms = int(time.time() * 1000)
    arrival_ms = int(Decimal(str(kin["approximateArrivalTimestamp"])) * 1000)

    item = {
        "device": device,
        "ts": msg["ts"],
        "seq": msg["seq"],
        "ingest_ts": msg.get("ingest_ts"),         # chegada no IoT Core (ms)
        "kinesis_arrival_ts": arrival_ms,          # chegada no Kinesis (ms)
        "processed_ts": now_ms,                    # gravacao pela Lambda (ms)
        "missing": [m for m in MEASURES if m not in msg],  # sensores que falharam
    }
    item.update({m: msg[m] for m in MEASURES if m in msg})
    item = {k: v for k, v in item.items() if v is not None}

    try:
        TABLE.put_item(
            Item=item,
            # Grava se a estacao ainda nao existe ou se a leitura e mais nova.
            # (ts, seq) desempata leituras no mesmo segundo.
            ConditionExpression="attribute_not_exists(device) OR #ts < :ts OR (#ts = :ts AND #seq < :seq)",
            ExpressionAttributeNames={"#ts": "ts", "#seq": "seq"},
            ExpressionAttributeValues={":ts": msg["ts"], ":seq": msg["seq"]},
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False  # duplicata ou atrasada: estado atual ja e mais novo
        raise
