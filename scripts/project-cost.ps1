<#
.SYNOPSIS
  Custo do projeto por dia e servico (Cost Explorer, filtrado pela tag Project=estacao-iot) e situacao do Budget.

.DESCRIPTION
  O Cost Explorer atualiza com atraso de ate ~24 h, e so conta recursos com a tag.
  Parte do custo do IoT Core (mensagens) nao e atribuivel por tag e fica de fora.
  Cada chamada da API do Cost Explorer custa US$ 0,01.

.EXAMPLE
  .\scripts\project-cost.ps1 -Start 2026-12-27
#>
param(
  [string]$Start = '2026-12-27',
  [string]$End = (Get-Date).ToUniversalTime().AddDays(1).ToString('yyyy-MM-dd'),
  [string]$AwsProfile = $(if ($env:AWS_PROFILE) { $env:AWS_PROFILE } else { 'default' })
)

$ErrorActionPreference = 'Stop'

$filterFile = New-TemporaryFile
'{"Tags":{"Key":"Project","Values":["estacao-iot"]}}' | Set-Content $filterFile -Encoding ascii

$raw = aws ce get-cost-and-usage --time-period "Start=$Start,End=$End" --granularity DAILY `
  --metrics UnblendedCost --filter "file://$filterFile" --group-by Type=DIMENSION,Key=SERVICE `
  --profile $AwsProfile --output json
Remove-Item $filterFile
if ($LASTEXITCODE -ne 0) { throw 'GetCostAndUsage falhou' }

$rows = foreach ($day in ($raw | Out-String | ConvertFrom-Json).ResultsByTime) {
  foreach ($g in $day.Groups) {
    [pscustomobject]@{
      dia     = $day.TimePeriod.Start
      servico = $g.Keys[0]
      usd     = [math]::Round([double]$g.Metrics.UnblendedCost.Amount, 4)
    }
  }
}
$rows = $rows | Where-Object usd -gt 0

Write-Host '--- Por dia e servico'
$rows | Format-Table -AutoSize | Out-String -Width 200 | Write-Host
Write-Host '--- Por servico (periodo)'
$rows | Group-Object servico | ForEach-Object {
  [pscustomobject]@{ servico = $_.Name; usd = [math]::Round(($_.Group | Measure-Object usd -Sum).Sum, 4) }
} | Sort-Object usd -Descending | Format-Table -AutoSize | Out-String -Width 200 | Write-Host
Write-Host ("Total do periodo: US$ {0:N4}" -f ($rows | Measure-Object usd -Sum).Sum)

Write-Host '--- Budget'
$account = aws sts get-caller-identity --profile $AwsProfile --query Account --output text
aws budgets describe-budget --account-id $account --budget-name estacao-budget-lab `
  --profile $AwsProfile --query 'Budget.CalculatedSpend' --output json | Write-Host
