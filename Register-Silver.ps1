$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$n='GDELT Spark Silver'
$who=[Security.Principal.WindowsIdentity]::GetCurrent().Name
$p=New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
$s=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([timespan]::Zero) -RestartCount 5 -RestartInterval (New-TimeSpan -Minutes 2) -MultipleInstances IgnoreNew
$a=New-ScheduledTaskAction -Execute (Get-Command pwsh.exe).Source -Argument ('-NoProfile -WindowStyle Hidden -File "'+(Resolve-Path start_silver.ps1).Path+'"') -WorkingDirectory $PWD.Path
$t=New-ScheduledTaskTrigger -AtLogOn -User $who
$t.Delay='PT1M'
if (!(Get-ScheduledTask -TaskName $n -ErrorAction SilentlyContinue)) {
    Register-ScheduledTask -TaskName $n -Action $a -Trigger $t -Settings $s -Principal $p | Select-Object TaskName,State
}
Start-ScheduledTask -TaskName $n
