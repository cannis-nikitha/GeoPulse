# GeoPulse - OPTIONAL road-routing graph for OSRM (car profile, MLD algorithm).
# Downloads the BBBike "NewYork" OpenStreetMap extract (~150 MB, ODbL) and preprocesses it
# (needs ~4 GB free RAM for Docker and ~1 GB disk). Then: docker compose --profile routing up -d
# Native tools (docker, python logging) write progress to stderr; in Windows PowerShell 5.1 that
# must not be fatal, so failures are detected through $LASTEXITCODE instead.
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$data = Join-Path (Get-Location) "data\osrm"
New-Item -ItemType Directory -Force $data | Out-Null
if (-not (Test-Path "$data\nyc.osm.pbf")) {
    Write-Host "Downloading NYC OpenStreetMap extract (BBBike) ..."
    Invoke-WebRequest "https://download.bbbike.org/osm/bbbike/NewYork/NewYork.osm.pbf" -OutFile "$data\nyc.osm.pbf"
}
$img = "ghcr.io/project-osrm/osrm-backend:v5.27.1"
docker run --rm -v "${data}:/data" $img osrm-extract -p /opt/car.lua /data/nyc.osm.pbf
if ($LASTEXITCODE -ne 0) { throw "OSRM step failed: osrm-extract" }
docker run --rm -v "${data}:/data" $img osrm-partition /data/nyc.osrm
if ($LASTEXITCODE -ne 0) { throw "OSRM step failed: osrm-partition" }
docker run --rm -v "${data}:/data" $img osrm-customize /data/nyc.osrm
if ($LASTEXITCODE -ne 0) { throw "OSRM step failed: osrm-customize" }
Write-Host "OSRM graph ready. Start it: docker compose --profile routing up -d" -ForegroundColor Green
