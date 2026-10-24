# GeoPulse - one-time setup on Windows 10/11 (PowerShell, from the project root).
# Prerequisites: Python 3.11, Docker Desktop (WSL2 backend) running, Kaggle CSVs in data\raw\.
# Native tools (docker, python logging) write progress to stderr; in Windows PowerShell 5.1 that
# must not be fatal, so failures are detected through $LASTEXITCODE instead.
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)

Write-Host "[1/5] Installing Python dependencies" -ForegroundColor Cyan
python -m pip install -r requirements.txt

Write-Host "[2/5] Building and starting Kafka, HBase and the Spark runtime (first build ~5 min)" -ForegroundColor Cyan
docker compose --profile all up -d --build

Write-Host "[3/5] Running the ETL pipeline" -ForegroundColor Cyan
python run_etl.py
if ($LASTEXITCODE -gt 1) { throw "ETL failed - see outputs/logs/" }

Write-Host "[4/5] Running Spark RDD, SQL and ML jobs" -ForegroundColor Cyan
.\scripts\run_spark_jobs.ps1

Write-Host "[5/5] Verifying HBase (waits for the Thrift server)" -ForegroundColor Cyan
$ok = $false
foreach ($i in 1..12) {
    python -m src.storage.hbase_verify
    if ($LASTEXITCODE -eq 0) { $ok = $true; break }
    Start-Sleep -Seconds 10
}
if (-not $ok) { Write-Host "HBase not verified yet - retry: python -m src.storage.hbase_verify" -ForegroundColor Yellow }

Write-Host "`nSetup complete. Launch the dashboard with: .\scripts\start_dashboard.ps1" -ForegroundColor Green
