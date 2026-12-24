$ErrorActionPreference = "Stop"

$projectRoot = $PSScriptRoot

Set-Location $projectRoot

# Project environment
$env:PROJECT_ROOT = $projectRoot

# Python environment
$env:VIRTUAL_ENV = "$projectRoot\.venv"
$env:PYSPARK_PYTHON = "$projectRoot\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON

# Java configuration
$env:JAVA_HOME = (
    Get-Content "$projectRoot\config\java_home.txt" -Raw
).Trim()

# Kafka configuration
$env:KAFKA_HOME = (
    Get-Content "$projectRoot\config\kafka_home.txt" -Raw
).Trim()

$env:KAFKA_CONFIG = (
    Get-Content "$projectRoot\config\kafka_config.txt" -Raw
).Trim()

$env:KAFKA_HEAP_OPTS = "-Xms256m -Xmx512m"
$env:LOG_DIR = "D:\Kafka\logs"

# Spark configuration
$env:SPARK_LOCAL_IP = "127.0.0.1"
$env:SPARK_LOCAL_DIRS = "$projectRoot\cache\spark"
$env:PYSPARK_SUBMIT_ARGS = "--driver-memory 1g pyspark-shell"

# Cache and temporary storage
$env:UV_CACHE_DIR = "$projectRoot\cache\uv"
$env:PIP_CACHE_DIR = "$projectRoot\cache\pip"
$env:TEMP = "$projectRoot\temp"
$env:TMP = "$projectRoot\temp"

# Jupyter storage
$env:JUPYTER_CONFIG_DIR = "$projectRoot\config\jupyter"
$env:JUPYTER_DATA_DIR = "$projectRoot\tools\jupyter"
$env:JUPYTER_RUNTIME_DIR = "$projectRoot\temp\jupyter_runtime"

# Create required directories
foreach ($folder in @(
    $env:JUPYTER_CONFIG_DIR,
    $env:JUPYTER_DATA_DIR,
    $env:JUPYTER_RUNTIME_DIR
)) {
    New-Item -ItemType Directory `
        -Path $folder -Force | Out-Null
}

# Configure executable paths
$env:Path = "$projectRoot\.venv\Scripts;$env:JAVA_HOME\bin;$env:Path"

Write-Host "`n============================================" -ForegroundColor Cyan
Write-Host " GLOBAL NEWS INTELLIGENCE ENVIRONMENT" -ForegroundColor Cyan
Write-Host "============================================" -ForegroundColor Cyan

Write-Host "[OK] Project environment activated." -ForegroundColor Green
Write-Host "Python: $env:PYSPARK_PYTHON"
Write-Host "Java:   $env:JAVA_HOME"
Write-Host "Kafka:  $env:KAFKA_HOME"
Write-Host "Root:   $projectRoot"

