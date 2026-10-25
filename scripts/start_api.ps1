# GeoPulse smart-city API - http://localhost:8000/docs (needs: docker compose --profile core up -d)
Set-Location (Split-Path $PSScriptRoot -Parent)
$py = if (Test-Path .\.venv\Scripts\python.exe) { ".\.venv\Scripts\python.exe" } else { "python" }
& $py -m uvicorn src.api.main:app --host 127.0.0.1 --port 8000
