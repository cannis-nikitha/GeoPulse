# GeoPulse - verify Python packages, services and loaded data
Set-Location (Split-Path $PSScriptRoot -Parent)
.\.venv\Scripts\python.exe -m src.ops.verify
