"""Kinesis (alertas do Flink) -> SNS (e-mail), com cooldown por (estacao, tipo).

O Flink reavalia as regras a cada janela de 5 min: enquanto a condicao durar, ele emite o
mesmo alerta de novo. O cooldown evita um e-mail a cada 5 min. Ele e uma escrita condicional
no DynamoDB ("so grava se o ultimo envio foi ha mais de N min"), o que tambem torna a Lambda
idempotente frente a retentativas do lote (entrega pelo menos uma vez do Kinesis).
"""

import base64
import json
import logging
import os
import time

import boto3
from botocore.exceptions import ClientError

TABLE = boto3.resource("dynamodb").Table(os.environ["TABLE_NAME"])
SNS = boto3.client("sns")
TOPIC_ARN = os.environ["TOPIC_ARN"]
COOLDOWN_S = int(os.environ["COOLDOWN_MINUTES"]) * 60

log = logging.getLogger()
log.setLevel(logging.INFO)

TITULOS = {
    "queda_pressao": "Queda de pressao (possivel frente fria)",
    "temp_divergente": "Sensores de temperatura divergentes",
    "estacao_silenciosa": "Estacao sem enviar dados",
    "estacao_retomou": "Estacao voltou a enviar dados",
}


def handler(event, context):
    failures = []
    enviados = suprimidos = 0

    for record in event["Records"]:
        kin = record["kinesis"]
        try:
            alerta = json.loads(base64.b64decode(kin["data"]))
            chave = f'{alerta["device"]}#{alerta["tipo"]}'
        except (ValueError, KeyError) as e:
            log.warning("alerta malformado descartado seq_kinesis=%s: %s", kin["sequenceNumber"], e)
            continue

        try:
            if not reservar(chave, alerta):
                suprimidos += 1
                continue
            try:
                publicar(alerta)
                enviados += 1
            except ClientError:
                # Libera a reserva para a retentativa conseguir enviar.
                TABLE.delete_item(Key={"pk": chave})
                raise
        except ClientError as e:
            log.error("falha seq_kinesis=%s: %s", kin["sequenceNumber"], e)
            failures.append({"itemIdentifier": kin["sequenceNumber"]})
            break

    log.info("lote=%d enviados=%d suprimidos_cooldown=%d falhas=%d",
             len(event["Records"]), enviados, suprimidos, len(failures))
    return {"batchItemFailures": failures}


def reservar(chave, alerta):
    """Grava o envio se nao houve outro desta chave dentro do cooldown. False = suprimir."""
    agora = int(time.time())
    try:
        TABLE.put_item(
            Item={
                "pk": chave,
                "enviado_em": agora,
                "expira_em": agora + COOLDOWN_S,  # atributo de TTL: o DynamoDB apaga sozinho
                "alerta": json.dumps(alerta),
            },
            ConditionExpression="attribute_not_exists(pk) OR enviado_em < :limite",
            ExpressionAttributeValues={":limite": agora - COOLDOWN_S},
        )
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise


def publicar(alerta):
    titulo = TITULOS.get(alerta["tipo"], alerta["tipo"])
    corpo = "\n".join([
        f"{titulo}",
        "",
        f"Estacao:  {alerta['device']}",
        f"Quando:   {alerta.get('event_time')} (UTC, tempo do evento)",
        f"Valor:    {alerta.get('valor')}",
        f"Limiar:   {alerta.get('limiar')}",
        f"Detalhe:  {alerta.get('detalhe')}",
        "",
        f"Novos alertas deste tipo para esta estacao ficam suprimidos por {COOLDOWN_S // 60} min.",
    ])
    SNS.publish(
        TopicArn=TOPIC_ARN,
        Subject=f"[estacao-iot] {titulo} - {alerta['device']}"[:100],  # limite do SNS
        Message=corpo,
    )
