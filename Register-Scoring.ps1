$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$n='GDELT Anomaly Scoring'
if (!(Get-ScheduledTask -TaskName $n -ErrorAction SilentlyContinue)) {
    $a=New-ScheduledTaskAction -Execute (Resolve-Path .venv/Scripts/pythonw.exe).Path -Argument ('"'+(Resolve-Path src/models/score_events.py).Path+'"') -WorkingDirectory $PWD.Path
    $p=New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
    $t=New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 2)
    $s=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 15)
    Register-ScheduledTask -TaskName $n -Action $a -Settings $s -Trigger $t -Principal $p
}
Start-ScheduledTask -TaskName $n
