[CmdletBinding()]
param([ValidateSet('Start','Restart','Status','Install')][string]$Mode='Status')
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$svc=@('GDELT Local Kafka','GDELT Spark Silver','GDELT Dashboard')
$jobs=@('GDELT Events Collector','GDELT Kafka Publisher','GDELT Gold Refresh','GDELT Anomaly Scoring')
$names=$svc+$jobs
function Get-ProjectTask([string]$name){
    $task=Get-ScheduledTask -TaskPath '\' -TaskName $name
    if($task.Actions.Count -ne 1 -or $task.Actions.WorkingDirectory -ne $PSScriptRoot -or $task.Settings.MultipleInstances -ne 'IgnoreNew'){throw "Unexpected configuration for $name"}
    return $task
}
function Test-LocalPort([int]$port){
    $tcp=[Net.Sockets.TcpClient]::new()
    try {return ($tcp.ConnectAsync('127.0.0.1',$port).Wait(1200) -and $tcp.Connected)} catch {return $false} finally {$tcp.Dispose()}
}
function Start-ProjectTask([string]$name){
    $task=Get-ProjectTask $name
    if($task.State -eq 'Disabled'){Enable-ScheduledTask -InputObject $task | Out-Null}
    if((Get-ProjectTask $name).State -ne 'Running'){ Start-ScheduledTask -TaskName $name; Write-Output "Requested $name" }
}
foreach($name in $names){$null=Get-ProjectTask $name}
if($Mode -eq 'Install'){
    $folder=New-Item -ItemType Directory -Path ('temp/startup_'+(Get-Date -Format yyyyMMddHHmmss))
    $who=[Security.Principal.WindowsIdentity]::GetCurrent().Name
    foreach($name in $svc){
        $task=Get-ProjectTask $name
        Export-ScheduledTask -TaskName $name | Set-Content -Encoding Unicode -LiteralPath (Join-Path $folder.FullName ($name+'.xml'))
        $logon=New-ScheduledTaskTrigger -AtLogOn -User $who
        if($name -eq $svc[1]){$logon.Delay='PT1M'}
        $retry=New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(4) -RepetitionInterval (New-TimeSpan -Minutes 3)
        Set-ScheduledTask -TaskName $name -Trigger @($logon,$retry) | Out-Null
        Write-Output "$name logon and retry configured"
    }
    Write-Output "Trigger backups $($folder.FullName)"
}
if($Mode -eq 'Restart'){
    # Pause new launches only. Finish in-flight publications before closing the services.
    $paused=@()
    try{
        foreach($name in ($jobs+$svc)){
            $task=Get-ProjectTask $name
            if($task.State -ne 'Disabled'){
                Disable-ScheduledTask -TaskName $name | Out-Null
                $paused+=$name
            }
        }
        $until=(Get-Date).AddMinutes(4)
        $scheduler=New-Object -ComObject Schedule.Service
        $scheduler.Connect()
        do {
            $busy=@($scheduler.GetRunningTasks(0) | Where-Object {$_.Name -in $jobs})
            if(!$busy.Count){break}
            Start-Sleep -Seconds 3
        }while((Get-Date) -lt $until)
        if($busy.Count){throw 'A pipeline writer is still busy. Retry after it finishes.'}
        foreach($name in @($svc[2],$svc[1],$svc[0])){
            Stop-ScheduledTask -TaskName $name
        }
        Start-Sleep -Seconds 6
        if((Test-LocalPort 9092) -or (Test-LocalPort 8501)){throw 'A listener is still active. Inspect the task list.'}
        Write-Output "Stopped project listeners at $(Get-Date -Format s)"
    }finally{
        foreach($name in $paused){Enable-ScheduledTask -TaskName $name | Out-Null}
    }
}
if($Mode -in 'Restart','Start'){
    Start-ProjectTask $svc[0]
    Start-ProjectTask $jobs[0]
    Start-ProjectTask $svc[2]
    $until=(Get-Date).AddMinutes(3)
    while(!(Test-LocalPort 9092)){
        if((Get-Date) -gt $until){throw 'Kafka startup timed out. Check logs/server.log'}
        Start-Sleep -Seconds 3
    }
    Start-ProjectTask $jobs[1]
    Start-ProjectTask $svc[1]
    foreach($name in $jobs[2..3]){Start-ProjectTask $name}
}
foreach($name in $names){
    $task=Get-ProjectTask $name
    $info=Get-ScheduledTaskInfo -TaskName $name
    Write-Output "$name $($task.State) last=$($info.LastRunTime) next=$($info.NextRunTime) result=$($info.LastTaskResult)"
}
Write-Output "Kafka $(Test-LocalPort 9092) Dashboard $(Test-LocalPort 8501)"
if(Test-Path tools/class_check.py){& .venv/Scripts/python.exe tools/class_check.py}
