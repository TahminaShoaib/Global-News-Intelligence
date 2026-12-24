[CmdletBinding()]
param([ValidateRange(1,90)][int]$Minutes=20,[switch]$Open)
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$python=(Resolve-Path .venv/Scripts/python.exe).Path
$until=(Get-Date).AddMinutes($Minutes)
do{
    Write-Output (Get-Date -Format 'yyyy-MM-dd HH:mm:ss')
    & $python tools/class_check.py
    if($LASTEXITCODE -eq 0){
        if($Open){Start-Process 'http://127.0.0.1:8501/'}
        return
    }
    if((Get-Date) -ge $until){break}
    Start-Sleep -Seconds 30
}while($true)
Write-Warning 'Not fully reconciled yet. The background tasks continue. Review the WAIT lines in the manual.'
exit 2
