$ErrorActionPreference='Stop'
. "$PSScriptRoot/activate_project.ps1"
$env:PYSPARK_SUBMIT_ARGS='--driver-memory 1500m pyspark-shell'
$log="$PSScriptRoot/logs/silver-stream.log"
if ((Test-Path $log) -and (Get-Item $log).Length -gt 5000000) {
    Move-Item -LiteralPath $log -Destination "$log.previous" -Force
}
# Windows PowerShell treats Spark stderr warnings as errors under Stop.
$ErrorActionPreference='Continue'
& "$env:PYSPARK_PYTHON" -u "$PSScriptRoot/src/streaming/silver_stream.py" 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
exit $LASTEXITCODE

