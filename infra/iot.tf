# Passo 2: identidade do dispositivo no IoT Core.
#
# A chave privada e gerada localmente (scripts/new-device-csr.ps1) e nunca sai da maquina:
# o Terraform recebe so o CSR, e o IoT Core assina o certificado. Nada secreto vai para o estado.

data "aws_iot_endpoint" "data_ats" {
  endpoint_type = "iot:Data-ATS"
}

resource "aws_iot_thing" "device" {
  for_each = var.devices
  name     = each.key
}

resource "aws_iot_certificate" "device" {
  for_each = var.devices
  csr      = file("${path.module}/../certs/${each.key}/device.csr")
  active   = true
}

# Vincula o certificado ao thing. E isso que preenche iot:Connection.Thing.ThingName na politica.
resource "aws_iot_thing_principal_attachment" "device" {
  for_each  = var.devices
  thing     = aws_iot_thing.device[each.key].name
  principal = aws_iot_certificate.device[each.key].arn
}

# Uma politica para todos os dispositivos, usando variaveis de politica:
# cada certificado so conecta com client ID = nome do proprio thing e so publica no proprio topico.
# "$${...}" escapa a interpolacao do Terraform; o IoT Core recebe "${iot:...}".
resource "aws_iot_policy" "device" {
  name = "${local.name_prefix}-device-policy-${var.env}"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ConnectAsOwnThing"
        Effect   = "Allow"
        Action   = "iot:Connect"
        Resource = "arn:aws:iot:${var.region}:${local.account_id}:client/$${iot:Connection.Thing.ThingName}"
        Condition = {
          Bool = { "iot:Connection.Thing.IsAttached" = "true" }
        }
      },
      {
        Sid      = "PublishOwnTelemetry"
        Effect   = "Allow"
        Action   = "iot:Publish"
        Resource = "arn:aws:iot:${var.region}:${local.account_id}:topic/estacao/$${iot:Connection.Thing.ThingName}/telemetria"
      },
    ]
  })
}

resource "aws_iot_policy_attachment" "device" {
  for_each = var.devices
  policy   = aws_iot_policy.device.name
  target   = aws_iot_certificate.device[each.key].arn
}
