$ErrorActionPreference = "Stop"

. "$PSScriptRoot\activate_project.ps1"
$projectsRoot = Split-Path -Parent $PSScriptRoot

Write-Host "`nStarting JupyterLab..." -ForegroundColor Green

& "$PSScriptRoot\.venv\Scripts\python.exe" `
    -m jupyterlab `
    --ServerApp.ip=127.0.0.1 `
    --ServerApp.port=8888 `
    --ServerApp.root_dir="$projectsRoot"
