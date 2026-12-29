<#
.SYNOPSIS
  Gera chave privada e CSR de um dispositivo em certs/<Device>/ (pasta fora do git).

.DESCRIPTION
  A chave privada nunca sai desta maquina: o Terraform envia so o CSR ao IoT Core,
  que devolve o certificado assinado. RSA 2048 por compatibilidade com o mbedTLS do ESP32.
  Nao sobrescreve uma chave existente (trocar a chave exige um novo certificado).

.EXAMPLE
  .\scripts\new-device-csr.ps1 -Device estacao-01
#>
param(
  [Parameter(Mandatory)]
  [ValidatePattern('^[a-zA-Z0-9_-]{1,64}$')]
  [string]$Device,

  [string]$OpenSsl = 'openssl'
)

$ErrorActionPreference = 'Stop'

# openssl do Git for Windows, se nao houver outro no PATH
if (-not (Get-Command $OpenSsl -ErrorAction SilentlyContinue)) {
  $gitOpenSsl = 'C:\Program Files\Git\usr\bin\openssl.exe'
  if (Test-Path $gitOpenSsl) { $OpenSsl = $gitOpenSsl } else { throw 'openssl nao encontrado. Informe -OpenSsl <caminho>.' }
}

$dir = Join-Path $PSScriptRoot "..\certs\$Device"
$key = Join-Path $dir 'device.key'
$csr = Join-Path $dir 'device.csr'
New-Item -ItemType Directory -Force -Path $dir | Out-Null

if (Test-Path $key) {
  Write-Host "Chave ja existe, mantida: $key"
} else {
  & $OpenSsl genrsa -out $key 2048
  if ($LASTEXITCODE -ne 0) { throw 'falha ao gerar a chave' }
}

# O CN e informativo; a identidade no IoT Core vem do vinculo certificado <-> thing.
& $OpenSsl req -new -key $key -out $csr -subj "/CN=$Device"
if ($LASTEXITCODE -ne 0) { throw 'falha ao gerar o CSR' }

Write-Host "OK: $csr"
