<#
.SYNOPSIS
  Estacao simulada: grava leituras direto no Kinesis raw (sem passar pelo IoT Core) para testar as regras.

.DESCRIPTION
  Usa o tempo ATUAL como ts. Isso importa: o watermark do Flink e calculado por shard, nao por
  estacao. As estacoes reais ja empurraram o watermark ate "agora - 30 s"; leituras simuladas com
  ts no passado chegariam atrasadas e seriam descartadas pelas janelas.

  Sem ingest_ts (nao passa pela regra IoT). A estacao simulada tambem aparece no estado atual
  (DynamoDB) e no data lake, com o nome escolhido em -Device.

.EXAMPLE
  # Queda de 0,1 hPa/min e DHT11 6 C acima do BMP180, por 25 min
  .\scripts\simulate-device.ps1 -Minutes 25 -DropPerMinute 0.1 -TempDiff 6

.EXAMPLE
  # Passo 8: a cada 3a leitura, ts 20 s no passado (fora de ordem, dentro do watermark);
  # a cada 5a, ts 400 s no passado (janela ja fechada: o Flink descarta)
  .\scripts\simulate-device.ps1 -Minutes 15 -LateEvery 3 -LateSeconds 20 -VeryLateEvery 5 -VeryLateSeconds 400
#>
param(
  [string]$Device = 'estacao-sim',
  [int]$Minutes = 25,
  [int]$IntervalSeconds = 10,
  [double]$PressureStart = 920.0,
  [double]$DropPerMinute = 0.1,   # hPa por minuto
  [double]$TempBmp = 25.0,
  [double]$TempDiff = 0.0,        # temp_dht = temp_bmp + TempDiff
  [double]$Humidity = 60,
  [int]$LateEvery = 0,            # 0 = desligado
  [int]$LateSeconds = 20,
  [int]$VeryLateEvery = 0,
  [int]$VeryLateSeconds = 400,
  [string]$Stream = 'estacao-telemetria-raw-lab',
  [string]$AwsProfile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { 'default' })
)

$ErrorActionPreference = 'Stop'
$inv = [Globalization.CultureInfo]::InvariantCulture
$start = [DateTimeOffset]::UtcNow
$seq = [int]($start.ToUnixTimeSeconds() % 1000000)  # seq novo a cada execucao
$firstSeq = $seq

while (([DateTimeOffset]::UtcNow - $start).TotalMinutes -lt $Minutes) {
  $now = [DateTimeOffset]::UtcNow
  $elapsedMin = ($now - $start).TotalMinutes
  $n = $seq - $firstSeq + 1
  $delay = 0; $tag = ''
  if ($VeryLateEvery -gt 0 -and $n % $VeryLateEvery -eq 0) { $delay = $VeryLateSeconds; $tag = " MUITO ATRASADA (-$VeryLateSeconds s)" }
  elseif ($LateEvery -gt 0 -and $n % $LateEvery -eq 0) { $delay = $LateSeconds; $tag = " atrasada (-$LateSeconds s)" }
  $payload = [ordered]@{
    device       = $Device
    ts           = $now.ToUnixTimeSeconds() - $delay
    seq          = $seq
    pressure_hpa = [math]::Round($PressureStart - $DropPerMinute * $elapsedMin, 1)
    temp_bmp     = $TempBmp
    temp_dht     = [math]::Round($TempBmp + $TempDiff, 1)
    humidity     = $Humidity
  }
  $json = $payload | ConvertTo-Json -Compress
  # partition key = nome da estacao, como a regra IoT faz com topic(2)
  aws kinesis put-record --stream-name $Stream --partition-key $Device --data $json `
    --cli-binary-format raw-in-base64-out --profile $AwsProfile --output text --query SequenceNumber | Out-Null
  if ($LASTEXITCODE -ne 0) { throw 'PutRecord falhou' }
  Write-Host ("{0:HH:mm:ss} seq={1} ts={5} p={2} tb={3} td={4}{6}" -f $now.UtcDateTime, $seq, $payload.pressure_hpa.ToString($inv), $payload.temp_bmp.ToString($inv), $payload.temp_dht.ToString($inv), $payload.ts, $tag)
  $seq++
  Start-Sleep -Seconds $IntervalSeconds
}
Write-Host "Fim: $Device, $Minutes min."
