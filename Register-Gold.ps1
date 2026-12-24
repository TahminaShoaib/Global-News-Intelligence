$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$n='GDELT Gold Refresh'
if (!(Get-ScheduledTask -TaskName $n -ErrorAction SilentlyContinue)) {
    $a=New-ScheduledTaskAction -Execute (Get-Command pwsh.exe).Source -Argument ('-NoProfile -WindowStyle Hidden -File "'+(Resolve-Path start_gold.ps1).Path+'"') -WorkingDirectory $PWD.Path
    $p=New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
    $t=New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(2) -RepetitionInterval (New-TimeSpan -Minutes 2)
    $s=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 20)
    Register-ScheduledTask -TaskName $n -Action $a -Settings $s -Trigger $t -Principal $p
}
Start-ScheduledTask -TaskName $n
