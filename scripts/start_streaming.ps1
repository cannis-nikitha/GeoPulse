# GeoPulse - start the streaming pipeline (historical replay through Kafka).
#   1. Spark Structured Streaming consumer (in the spark container, writes Parquet + HBase)
#   2. Kafka replay producer (on this machine)
# Usage: .\scripts\start_streaming.ps1 [-City Delhi] [-Start 2020-06-01] [-End 2020-06-07] [-Interval 0.2] [-Reset]
param([string]$City = "", [string]$Start = "2020-06-01", [string]$End = "2020-06-07",
      [double]$Interval = 0.2, [int]$InjectMalformed = 50, [switch]$Reset)
$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)

docker compose --profile stream --profile legacy --profile spark up -d | Out-Null
$consumerArgs = @("start-consumer")
if ($Reset) { $consumerArgs += "--reset" }
python -m src.ops.stream_control @consumerArgs
Write-Host "Waiting 25 s for the Structured Streaming queries to start ..."
Start-Sleep -Seconds 25

$producerArgs = @("start-producer", "--start", $Start, "--end", $End, "--interval", $Interval,
                  "--inject-malformed", $InjectMalformed)
if ($City) { $producerArgs += @("--city", $City) }
python -m src.ops.stream_control @producerArgs
Write-Host "Streaming started. Watch it on the dashboard: Streaming operations page." -ForegroundColor Green
Write-Host "Stop with: .\scripts\stop_streaming.ps1"
