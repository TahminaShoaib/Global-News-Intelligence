$ErrorActionPreference='Stop'
. "$PSScriptRoot/activate_project.ps1"
$env:PYSPARK_SUBMIT_ARGS='--driver-memory 1350m pyspark-shell'
$log="$PSScriptRoot/logs/gold-refresh.log"
if ((Test-Path $log) -and (Get-Item $log).Length -gt 5000000) {
    Move-Item -LiteralPath $log -Destination "$log.previous" -Force
}
# Windows PowerShell treats Spark stderr warnings as errors under Stop.
$ErrorActionPreference='Continue'
& "$env:PYSPARK_PYTHON" -u "$PSScriptRoot/src/analytics/refresh_gold.py" 2>&1 | Out-File -FilePath $log -Append -Encoding utf8
exit $LASTEXITCODE

