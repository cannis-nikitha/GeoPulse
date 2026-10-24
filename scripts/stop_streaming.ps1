# GeoPulse - stop the replay producer and the Structured Streaming consumer gracefully.
Set-Location (Split-Path $PSScriptRoot -Parent)
python -m src.ops.stream_control stop-producer
python -m src.ops.stream_control stop-consumer
