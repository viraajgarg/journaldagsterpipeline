# Starts Dagster (web UI + daemon for schedules and sensors) for the journal pipeline.
#   powershell -ExecutionPolicy Bypass -File C:\workarea\design\journaldagsterpipeline\scripts\start_dagster.ps1
# UI: http://localhost:3000. Keep this window open: schedules and sensors run only while it runs.
$ErrorActionPreference = "Stop"
$project = Split-Path -Parent $PSScriptRoot
$env:DAGSTER_HOME = Join-Path $project "dagster_home"
$env:PYTHONUTF8 = "1"
Set-Location $project
& (Join-Path $project ".venv\Scripts\dagster.exe") dev -m journal_dagster.definitions -h 127.0.0.1 -p 3000
