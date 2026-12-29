<#
.SYNOPSIS
  Depois do terraform apply: grava o certificado do dispositivo e a Amazon Root CA 1 em certs/<Device>/
  e mostra o endpoint MQTT, para preencher o secrets.h do firmware.

.EXAMPLE
  .\scripts\export-device-cert.ps1 -Device estacao-01
#>
param(
  [Parameter(Mandatory)]
  [ValidatePattern('^[a-zA-Z0-9_-]{1,64}$')]
  [string]$Device
)

$ErrorActionPreference = 'Stop'
Remove-Item Env:OTEL_TRACES_EXPORTER -ErrorAction SilentlyContinue

$infra = Join-Path $PSScriptRoot '..\infra'
$dir = Join-Path $PSScriptRoot "..\certs\$Device"
if (-not (Test-Path (Join-Path $dir 'device.key'))) { throw "Chave nao encontrada em $dir. Rode new-device-csr.ps1 antes." }

$certs = terraform "-chdir=$infra" output -json device_certificate_pem | ConvertFrom-Json
$pem = $certs.$Device
if (-not $pem) { throw "Sem certificado para '$Device' no estado. Ele esta em var.devices e o apply foi feito?" }
$endpoint = terraform "-chdir=$infra" output -raw iot_endpoint

# LF e sem BOM: o mbedTLS e o firmware nao precisam de CRLF
[IO.File]::WriteAllText((Join-Path $dir 'device.crt'), ($pem -replace "`r`n", "`n"))
Invoke-WebRequest -Uri 'https://www.amazontrust.com/repository/AmazonRootCA1.pem' -OutFile (Join-Path $dir 'AmazonRootCA1.pem') -UseBasicParsing

Write-Host "Arquivos em $((Resolve-Path $dir).Path):"
Write-Host '  AmazonRootCA1.pem -> CA_CERT'
Write-Host '  device.crt        -> CLIENT_CERT'
Write-Host '  device.key        -> CLIENT_KEY'
Write-Host "MQTT_HOST: $endpoint"
