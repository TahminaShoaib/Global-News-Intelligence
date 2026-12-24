$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$exe=(Resolve-Path temp/cloudflared-2026.12.1.exe).Path
if((Get-FileHash $exe).Hash -ne 'a2d069c637a199e208a83fc38247ae7cccd128d90d2335ed74f31224cb83db3b'){throw 'Unexpected Cloudflare executable. Check the official release.'}
if((Invoke-RestMethod 'http://127.0.0.1:8501/_stcore/health' -NoProxy -TimeoutSec 8) -ne 'ok'){throw 'Start the local dashboard first.'}
$log=Join-Path $PWD ('temp/quick-'+(Get-Date -Format yyyyMMddHHmmss)+'.log')
$pidFile=Join-Path $PWD 'temp/class-tunnel.json'
if(Test-Path $pidFile){
    $last=Get-Content $pidFile -Raw | ConvertFrom-Json
    $prior=Get-Process -Id $last.id -ErrorAction SilentlyContinue
    if($prior -and $prior.Path -eq $exe -and $prior.StartTime.Ticks.ToString() -eq $last.started){
        Write-Output "Existing class tunnel $($last.url)"
        return
    }
}
$p=Start-Process -FilePath $exe -ArgumentList 'tunnel --no-autoupdate --url http://127.0.0.1:8501' -WindowStyle Hidden -RedirectStandardError $log -PassThru
$started=$p.StartTime.Ticks.ToString()
for($i=0;$i -lt 40;$i++){
    Start-Sleep -Seconds 1
    $lines=Get-Content $log -Raw
    if(!$lines){continue}
    $url=[regex]::Match([string]$lines,'https://(?!api\.)[a-z0-9-]+\.trycloudflare\.com').Value
    if($url -and $lines -match 'Registered tunnel connection'){break}
    if($p.HasExited){throw "Cloudflare stopped. Check $log and retry."}
}
if(!$url -or $lines -notmatch 'Registered tunnel connection'){
    if(!$p.HasExited){$p.Kill()}
    throw "No registered connection. Check $log."
}
@{id=$p.Id;url=$url;started=$started;log=$log}|ConvertTo-Json|Set-Content $pidFile
Write-Output "Anyone with this link can access the dashboard: $url"

