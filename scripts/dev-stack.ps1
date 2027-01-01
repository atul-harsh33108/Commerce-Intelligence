<#
.SYNOPSIS
  Build, start, stop, restart and check the Go services on Windows without Docker.

.DESCRIPTION
  `docker compose --profile apps up -d --build` is the supported way to run everything, and it is
  what the README documents. This script exists for the development loop it cannot serve: rebuilding
  one service and restarting only that one, in seconds, against the infrastructure containers.

  It is deliberately PowerShell rather than bash. On Windows, starting background processes from Git
  Bash produces a process that the same shell cannot reliably kill later - `pkill -f` matches
  nothing, because the process was started by a POSIX emulation layer and is owned by Windows.

.EXAMPLE
  .\scripts\dev-stack.ps1 build
  .\scripts\dev-stack.ps1 start
  .\scripts\dev-stack.ps1 restart catalog-service
  .\scripts\dev-stack.ps1 status
  .\scripts\dev-stack.ps1 stop
#>
param(
    [Parameter(Position = 0)]
    [ValidateSet('build', 'start', 'stop', 'restart', 'status')]
    [string]$Action = 'status',

    [Parameter(Position = 1)]
    [string]$Service
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$platform = Join-Path $root 'ecommerce-platform-go'
$logs = Join-Path $root '.logs'

# Start order matters, and only for the first two: everything else fails fast without the config
# server and would simply refuse to start.
$services = [ordered]@{
    'config-server'     = 8888
    'discovery-server'  = 8761
    'api-gateway'       = 9090   # actuator port; 8080 carries traffic
    'user-service'      = 8081
    'catalog-service'   = 8082
    'inventory-service' = 8083
    'order-service'     = 8084
    'payment-service'   = 8085
    'search-service'    = 8086
}

function Get-ServiceProcess([string]$name) {
    Get-CimInstance Win32_Process |
        Where-Object { $_.ExecutablePath -like "*ecommerce-platform-go\$name\bin\$name.exe" }
}

function Build-One([string]$name) {
    $svcDir = Join-Path $platform $name
    $binDir = Join-Path $svcDir 'bin'
    if (-not (Test-Path $binDir)) { New-Item -ItemType Directory -Path $binDir | Out-Null }
    $prevGoWork = $env:GOWORK
    Push-Location $svcDir
    try {
        $env:GOWORK = 'off'
        & go build -o "bin\$name.exe" ./cmd/server
        if ($LASTEXITCODE -ne 0) { throw "go build failed for $name (exit $LASTEXITCODE)" }
    } finally {
        $env:GOWORK = $prevGoWork
        Pop-Location
    }
    Write-Host "  $name : built" -ForegroundColor Cyan
}

function Start-One([string]$name) {
    $svcDir = Join-Path $platform $name
    $exe = Join-Path $svcDir "bin\$name.exe"
    if (-not (Test-Path $exe)) {
        Build-One $name
    }
    if (Get-ServiceProcess $name) {
        Write-Host "  $name : already running" -ForegroundColor DarkGray
        return
    }
    if (-not (Test-Path $logs)) { New-Item -ItemType Directory -Path $logs | Out-Null }
    Start-Process -FilePath $exe `
        -WorkingDirectory $svcDir `
        -RedirectStandardOutput (Join-Path $logs "$name.log") `
        -RedirectStandardError (Join-Path $logs "$name.err") `
        -WindowStyle Hidden | Out-Null
    Write-Host "  $name : started" -ForegroundColor Green
}

function Stop-One([string]$name) {
    $procs = Get-ServiceProcess $name
    if (-not $procs) { Write-Host "  $name : not running" -ForegroundColor DarkGray; return }
    $procs | ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
    Write-Host "  $name : stopped" -ForegroundColor Yellow
}

function Wait-Healthy([string]$name, [int]$port, [int]$timeoutSeconds = 30) {
    $deadline = (Get-Date).AddSeconds($timeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        try {
            $r = Invoke-RestMethod -Uri "http://localhost:$port/actuator/health" -TimeoutSec 2
            if ($r.status -eq 'UP') { return $true }
        } catch { }
        Start-Sleep -Seconds 1
    }
    return $false
}

$targets = if ($Service) { @($Service) } else { $services.Keys }

switch ($Action) {
    'build' {
        Write-Host "Building:" -ForegroundColor Cyan
        foreach ($name in $targets) { Build-One $name }
    }
    'start' {
        Write-Host "Starting:" -ForegroundColor Cyan
        foreach ($name in $targets) {
            Start-One $name
            # The config server is the one hard ordering constraint: everything else has
            # fail-fast enabled and refuses to start if it is not reachable yet.
            if ($name -eq 'config-server') {
                if (-not (Wait-Healthy $name 8888 30)) { throw "config-server never became healthy" }
            }
        }
    }
    'stop' {
        Write-Host "Stopping:" -ForegroundColor Cyan
        foreach ($name in $targets) { Stop-One $name }
    }
    'restart' {
        foreach ($name in $targets) { Stop-One $name }
        foreach ($name in $targets) { Build-One $name }
        Start-Sleep -Seconds 1
        foreach ($name in $targets) {
            Start-One $name
            if ($name -eq 'config-server') {
                if (-not (Wait-Healthy $name 8888 30)) { throw "config-server never became healthy" }
            }
        }
    }
    'status' {
        foreach ($name in $services.Keys) {
            $proc = Get-ServiceProcess $name
            $port = $services[$name]
            $health = 'n/a'
            if ($proc) {
                try { $health = (Invoke-RestMethod "http://localhost:$port/actuator/health" -TimeoutSec 2).status }
                catch { $health = 'starting' }
            }
            $pidText = if ($proc) { ($proc | Select-Object -First 1).ProcessId } else { '-' }
            '{0,-18} pid {1,-8} {2}' -f $name, $pidText, $health
        }
    }
}
