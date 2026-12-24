$ErrorActionPreference = "Stop"

. "$PSScriptRoot\activate_project.ps1"

Set-Location $env:KAFKA_HOME

Write-Host "`nStarting Apache Kafka..." -ForegroundColor Green
Write-Host "Broker: 127.0.0.1:9092"

& ".\bin\windows\kafka-server-start.bat" `
    "$env:KAFKA_CONFIG"
