<#
.SYNOPSIS
  Baixa do Maven Central o conector Kinesis (jar SQL, ja com todas as dependencias) para flink/estacao_job/lib/.

.DESCRIPTION
  O Managed Flink para Python aceita UM jar (propriedade "jarfile"). O jar "flink-sql-connector-*"
  e o uber-jar do conector, pronto para uso sem Maven. Os jars ficam fora do git (.gitignore).
  Rode uma vez antes do terraform plan; o Terraform empacota main.py + lib/ em zip.
#>
param(
  # 5.1.0: acrescenta source.reader.empty-records-fetch-interval (pausa entre leituras vazias).
  # A 5.0.0 refazia GetRecords sem pausa e causava throttling no shard (Passo 7b).
  [string]$Version = '5.1.0-1.20'
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'  # a barra de progresso deixa o download muito lento
$lib = Join-Path $PSScriptRoot '..\flink\estacao_job\lib'
New-Item -ItemType Directory -Force -Path $lib | Out-Null

$name = "flink-sql-connector-aws-kinesis-streams-$Version.jar"
$url = "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-aws-kinesis-streams/$Version/$name"
$dest = Join-Path $lib $name

# O Terraform empacota tudo de lib/: remove outras versoes do conector para nao irem juntas no zip.
Get-ChildItem $lib -Filter 'flink-sql-connector-aws-kinesis-streams-*.jar' | Where-Object Name -ne $name | Remove-Item -Verbose

if (Test-Path $dest) {
  Write-Host "Ja existe: $dest"
} else {
  Invoke-WebRequest -Uri $url -OutFile $dest -UseBasicParsing
  # Confere o SHA-1 publicado no Maven Central
  $content = (Invoke-WebRequest -Uri "$url.sha1" -UseBasicParsing).Content
  if ($content -is [byte[]]) { $content = [Text.Encoding]::ASCII.GetString($content) }
  $expected = $content.Trim().Split(' ')[0].ToLower()
  $actual = (Get-FileHash $dest -Algorithm SHA1).Hash.ToLower()
  if ($actual -ne $expected) { Remove-Item $dest; throw "SHA-1 nao confere ($actual != $expected)" }
  Write-Host "OK: $dest (SHA-1 conferido)"
}
