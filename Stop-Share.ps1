$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$last=Get-Content temp/class-tunnel.json -Raw|ConvertFrom-Json
$p=Get-Process -Id $last.id -ErrorAction SilentlyContinue
if(!$p){Write-Output 'Already stopped';return}
if($p.Path -ne (Resolve-Path temp/cloudflared-2026.12.1.exe).Path -or $p.StartTime.Ticks.ToString() -ne $last.started){throw 'Process identity changed. No action taken.'}
Stop-Process -InputObject $p
Write-Output 'Class tunnel stopped. Local service unchanged.'
