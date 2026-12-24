# Improve the polling budget without changing logon, power or restart settings.
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$base=(Get-Date).AddSeconds(15)
foreach($spec in @(
    @{name='GDELT Events Collector'; minutes=1; delay=0; script='live_events.py'},
    @{name='GDELT Kafka Publisher'; minutes=1; delay=20; script='publish_events.py'},
    @{name='GDELT Gold Refresh'; minutes=2; delay=75; script='start_gold.ps1'}
)){
    $task=Get-ScheduledTask -TaskName $spec.name
    if($task.Actions.WorkingDirectory -ne $PSScriptRoot -or $task.Actions.Arguments -notlike "*$($spec.script)*"){throw "Unexpected task action for $($spec.name)"}
    if($task.Triggers.Count -ne 1){throw "Unexpected trigger count"}
    $trigger=New-ScheduledTaskTrigger -Once -At $base.AddSeconds($spec.delay) -RepetitionInterval (New-TimeSpan -Minutes $spec.minutes)
    Set-ScheduledTask -TaskName $spec.name -Trigger $trigger | Out-Null
    $check=Get-ScheduledTask -TaskName $spec.name
    if ($check.Triggers.Repetition.Interval -ne "PT$($spec.minutes)M"){throw 'Trigger verification failed'}
    Write-Output "$($spec.name) $($check.Triggers.Repetition.Interval)"
}
