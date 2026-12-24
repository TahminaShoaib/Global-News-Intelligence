$ErrorActionPreference='Stop'
$root=(Resolve-Path "$PSScriptRoot/../..").Path
$jdk=(Get-Content "$root/config/java_home.txt" -Raw).Trim()
$out="$root/cache/stream_java"
New-Item -ItemType Directory -Force $out | Out-Null
& "$jdk/bin/javac.exe" -cp "$root/.venv/Lib/site-packages/pyspark/jars/*" -d $out "$PSScriptRoot/WindowsLocal.java"
if ($LASTEXITCODE) {throw 'Checkpoint adapter compilation failed'}
& "$jdk/bin/jar.exe" cf "$root/cache/windows-local.jar" -C $out gdelt
if ($LASTEXITCODE) {throw 'Checkpoint adapter packaging failed'}
