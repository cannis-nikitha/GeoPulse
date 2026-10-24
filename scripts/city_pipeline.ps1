# GeoPulse smart-city data pipeline (real NYC data). Re-runnable: unchanged inputs are skipped.
#   .\scripts\city_pipeline.ps1               ingest -> ETL -> PostGIS load -> views -> baselines -> lake sync
#   .\scripts\city_pipeline.ps1 -SkipIngest   reuse the raw lake zone
#   .\scripts\city_pipeline.ps1 -WithSpark    also run the Spark jobs (needs --profile spark)
param([switch]$SkipIngest, [switch]$WithSpark)
# Native tools (docker, python logging) write progress to stderr; in Windows PowerShell 5.1 that
# must not be fatal, so failures are detected through $LASTEXITCODE instead.
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$py = ".\.venv\Scripts\python.exe"
function Step($title, [scriptblock]$cmd) {
    Write-Host "`n=== $title ===" -ForegroundColor Cyan
    & $cmd
    if ($LASTEXITCODE -gt 1) { throw "$title failed (exit $LASTEXITCODE)" }
}
docker compose --profile core up -d | Out-Null
if (-not $SkipIngest) { Step "Ingestion (idempotent)" { & $py -m src.ingestion.run --all --workers 3 } }
Step "ETL (incremental)"            { & $py -m src.etl.city_pipeline }
Step "Database migrations"          { & $py -m src.db.migrate }
Step "Load clean zone into PostGIS" { & $py -m src.db.load }
Step "Refresh analytical views"     { & $py -m src.analytics.views }
Step "Incident surge baselines"     { & $py -m src.streaming.baselines }
Step "Sync data lake to MinIO"      { & $py -m src.lake.s3 sync }
if ($WithSpark) {
    docker compose --profile spark up -d | Out-Null
    foreach ($j in "export_incidents", "incident_aggregation", "hotspots", "pollution_analysis", "historical_stats") {
        Step "Spark job $j" { docker compose exec -T spark spark-submit --master "local[*]" --driver-memory 2g `
            --conf spark.ui.showConsoleProgress=false src/spark/city_jobs.py --job $j 2>&1 |
            Select-String -Pattern '^\{|FAILED' }
    }
}
Write-Host "`nPipeline complete. Start the API: .\scripts\start_api.ps1" -ForegroundColor Green
