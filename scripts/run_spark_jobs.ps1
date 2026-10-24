# GeoPulse - run the Spark batch jobs inside the `spark` Docker Compose service.
# Usage:  .\scripts\run_spark_jobs.ps1            # rdd, sql and ml
#         .\scripts\run_spark_jobs.ps1 rdd        # one job: rdd | sql | ml
param([ValidateSet("all", "rdd", "sql", "ml")][string]$Job = "all")
$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)

$jobs = @{ rdd = "src/spark/spark_rdd_demo.py"; sql = "src/spark/spark_sql_demo.py"; ml = "src/spark/spark_ml_demo.py" }
$selected = if ($Job -eq "all") { @("rdd", "sql", "ml") } else { @($Job) }

$state = docker inspect -f "{{.State.Status}}" geopulse-spark 2>$null
if ($state -ne "running") {
    Write-Host "Spark container not running - starting it (docker compose --profile spark up -d) ..."
    docker compose --profile spark up -d
}
foreach ($j in $selected) {
    Write-Host "`n=== Spark job: $j ($($jobs[$j])) ===" -ForegroundColor Cyan
    # Spark logs to stderr; in Windows PowerShell 5.1 stderr lines must not be treated as fatal.
    $ErrorActionPreference = "Continue"
    docker compose exec -T spark spark-submit --master "local[*]" --driver-memory 3g `
        --conf spark.ui.showConsoleProgress=false $jobs[$j] 2>&1 |
        ForEach-Object { "$_" } | Where-Object { $_ -notmatch " INFO | WARN |^\s*$" }
    $ErrorActionPreference = "Stop"
    if ($LASTEXITCODE -ne 0) { Write-Host "Job $j FAILED (exit $LASTEXITCODE)" -ForegroundColor Red; exit $LASTEXITCODE }
}
Write-Host "`nAll requested Spark jobs succeeded. Reports: outputs/reports/spark_*.json" -ForegroundColor Green
