$ErrorActionPreference='Stop'
. "$PSScriptRoot/activate_project.ps1"
$cfg="$PSScriptRoot/config/live-server.properties"
$j="$env:JAVA_HOME/bin/java.exe"
$libs="$env:KAFKA_HOME/libs/*"
if (!(Test-Path "$PSScriptRoot/data/kafka_live/meta.properties")) {
    throw 'Broker storage is not initialized'
}
& $j -Xms256m -Xmx512m "-Dkafka.logs.dir=$PSScriptRoot/logs" "-Dlog4j2.configurationFile=$env:KAFKA_HOME/config/log4j2.yaml" -cp $libs kafka.Kafka $cfg
exit $LASTEXITCODE
