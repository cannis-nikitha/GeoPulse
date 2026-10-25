# GeoPulse - verify Python packages, services and loaded data
Set-Location (Split-Path $PSScriptRoot -Parent)
$py = if (Test-Path .\.venv\Scripts\python.exe) { ".\.venv\Scripts\python.exe" } else { "python" }
& $py -m src.ops.verify
