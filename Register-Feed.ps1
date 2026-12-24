$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$who=[Security.Principal.WindowsIdentity]::GetCurrent().Name
$p=New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
foreach ($item in @('GDELT Local Kafka','GDELT Events Collector','GDELT Kafka Publisher')) {
    if (Get-ScheduledTask -TaskName $item -ErrorAction SilentlyContinue) { continue }
    if ($item -eq 'GDELT Local Kafka') {
        $a=New-ScheduledTaskAction -Execute (Get-Command pwsh.exe).Source -Argument ('-NoProfile -WindowStyle Hidden -File "'+(Resolve-Path start_live_kafka.ps1).Path+'"') -WorkingDirectory $PWD.Path
        $t=New-ScheduledTaskTrigger -AtLogOn -User $who
        $s=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -ExecutionTimeLimit ([timespan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 2)
    } else {
        $file=if ($item -eq 'GDELT Events Collector') {'live_events.py'} else {'publish_events.py'}
        $a=New-ScheduledTaskAction -Execute (Resolve-Path .venv/Scripts/pythonw.exe).Path -Argument ('"'+(Resolve-Path "src/ingestion/$file").Path+'"') -WorkingDirectory $PWD.Path
        $t=New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 1)
        $s=New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 20)
    }
    Register-ScheduledTask -TaskName $item -Action $a -Trigger $t -Settings $s -Principal $p
    Start-ScheduledTask -TaskName $item
}
