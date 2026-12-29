<#
.SYNOPSIS
  Roda uma consulta no Athena (workgroup estacao-lab) e mostra resultado, bytes lidos e tempo.

.DESCRIPTION
  O Athena e assincrono: StartQueryExecution devolve um id, GetQueryExecution informa o estado
  (QUEUED -> RUNNING -> SUCCEEDED/FAILED) e GetQueryResults le o resultado gravado no S3.

.EXAMPLE
  .\scripts\athena-query.ps1 "SELECT dt, device, count(*) FROM telemetria_raw WHERE dt = '2026-12-28' GROUP BY 1, 2"
#>
param(
  [Parameter(Mandatory)][string]$Sql,
  [string]$Workgroup = 'estacao-lab',
  [string]$Database = 'estacao_lab',
  [int]$MaxRows = 50,
  [string]$AwsProfile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { 'default' })
)

$ErrorActionPreference = 'Stop'

$id = aws athena start-query-execution --work-group $Workgroup --query-execution-context "Database=$Database" `
  --query-string $Sql --profile $AwsProfile --query QueryExecutionId --output text
if ($LASTEXITCODE -ne 0) { throw 'StartQueryExecution falhou' }

do {
  Start-Sleep -Seconds 1
  $q = (aws athena get-query-execution --query-execution-id $id --profile $AwsProfile --output json | Out-String | ConvertFrom-Json).QueryExecution
} while ($q.Status.State -in @('QUEUED', 'RUNNING'))

if ($q.Status.State -ne 'SUCCEEDED') { throw "Consulta $($q.Status.State): $($q.Status.StateChangeReason)" }

$s = $q.Statistics
Write-Host ("SUCCEEDED | lidos: {0:N0} bytes | motor: {1} ms | id: {2}" -f $s.DataScannedInBytes, $s.EngineExecutionTimeInMillis, $id)

$rows = (aws athena get-query-results --query-execution-id $id --max-items ($MaxRows + 1) --profile $AwsProfile --output json | Out-String | ConvertFrom-Json).ResultSet.Rows
$header = $rows[0].Data.VarCharValue
$rows | Select-Object -Skip 1 | ForEach-Object {
  $o = [ordered]@{}
  for ($i = 0; $i -lt $header.Count; $i++) { $o[$header[$i]] = $_.Data[$i].VarCharValue }
  [pscustomobject]$o
} | Format-Table -AutoSize | Out-String -Width 220 | Write-Host
