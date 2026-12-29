<#
.SYNOPSIS
  Le registros de um stream Kinesis pela CLI, decodifica e mostra a latencia de ingestao.

.DESCRIPTION
  Faz na mao o que um consumidor (Lambda, Flink) faz por baixo:
    1. ListShards        -> descobre os shards do stream
    2. GetShardIterator  -> pede um "cursor" em uma posicao do shard
    3. GetRecords        -> le um lote a partir do cursor e recebe o proximo cursor
  Data chega em base64; latencia = ingest_ts (ms, IoT Core) - ts (s, ESP32) * 1000.

.EXAMPLE
  .\scripts\read-kinesis.ps1                                # ultimos 5 min, todos os shards
  .\scripts\read-kinesis.ps1 -From TRIM_HORIZON             # desde o registro mais antigo retido (24 h)
  .\scripts\read-kinesis.ps1 -From LATEST -Follow           # so o que chegar daqui em diante, sem parar
#>
param(
  [string]$Stream = 'estacao-telemetria-raw-lab',
  [ValidateSet('AT_TIMESTAMP', 'TRIM_HORIZON', 'LATEST')]
  [string]$From = 'AT_TIMESTAMP',
  [int]$MinutesAgo = 5,
  [switch]$Follow,
  [string]$AwsProfile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { 'default' })
)

$ErrorActionPreference = 'Stop'

function Invoke-Aws {
  $out = & aws @args --profile $AwsProfile --output json
  if ($LASTEXITCODE -ne 0) { throw "aws $($args -join ' ') falhou" }
  $out | Out-String | ConvertFrom-Json
}

$shards = (Invoke-Aws kinesis list-shards --stream-name $Stream).Shards
Write-Host "Stream $Stream | shards: $($shards.ShardId -join ', ')"

$iterators = @{}
foreach ($s in $shards) {
  $iterArgs = @('kinesis', 'get-shard-iterator', '--stream-name', $Stream, '--shard-id', $s.ShardId, '--shard-iterator-type', $From)
  if ($From -eq 'AT_TIMESTAMP') {
    $iterArgs += @('--timestamp', [DateTimeOffset]::UtcNow.AddMinutes(-$MinutesAgo).ToUnixTimeSeconds())
  }
  $iterators[$s.ShardId] = (Invoke-Aws @iterArgs).ShardIterator
}

$total = 0
do {
  foreach ($id in @($iterators.Keys)) {
    # Um GetRecords pode voltar vazio mesmo com dados mais a frente; seguimos o cursor
    # ate MillisBehindLatest = 0 (leitor em dia com a ponta do shard).
    do {
      $res = Invoke-Aws kinesis get-records --shard-iterator $iterators[$id] --limit 100
      $iterators[$id] = $res.NextShardIterator
      foreach ($r in $res.Records) {
        $total++
        $json = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($r.Data))
        $m = $json | ConvertFrom-Json
        $lat = if ($m.ingest_ts -and $m.ts) { '{0,6} ms' -f ($m.ingest_ts - [long]$m.ts * 1000) } else { '   n/d' }
        # PartitionKey: o valor que escolheu o shard (aqui, o nome do thing)
        Write-Host ("{0} | pk={1,-10} | seq={2,-6} | lat={3} | {4}" -f $id, $r.PartitionKey, $m.seq, $lat, $json)
      }
      Start-Sleep -Milliseconds 250  # GetRecords: limite de 5 chamadas/s por shard
    } while ($res.MillisBehindLatest -gt 0)
  }
  if ($Follow) { Start-Sleep -Seconds 2 }
} while ($Follow)

if (-not $Follow) { Write-Host "Total: $total registro(s)" }
