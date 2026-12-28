# Run from any directory. No profiles, services, firewall rules, or global registrations.
[CmdletBinding()]
param([switch]$Verify)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$uv = (Get-Command uv -CommandType Application -ErrorAction Stop | Select-Object -First 1).Source
$venv = Join-Path $PSScriptRoot '.venv'
$oldEnv = $env:UV_PROJECT_ENVIRONMENT
$oldCache = $env:PYTHONPYCACHEPREFIX
Push-Location -LiteralPath $PSScriptRoot
try {
    $env:UV_PROJECT_ENVIRONMENT = $venv
    $env:PYTHONPYCACHEPREFIX = Join-Path $venv 'bytecode'
    $options = @('sync', '--frozen', '--python', '3.13')
    if (-not $Verify) { $options += '--no-dev' }
    & $uv @options
    if ($LASTEXITCODE -ne 0) { throw 'uv sync failed' }
    $windowsHost = $env:OS -eq 'Windows_NT'
    $cli = if ($windowsHost) { 'Scripts\agent-link.exe' } else { 'bin/agent-link' }
    $python = if ($windowsHost) { 'Scripts\python.exe' } else { 'bin/python' }
    $entry = Join-Path $venv $cli
    & $entry --help
    if ($LASTEXITCODE -ne 0) { throw 'Agent Link entry point failed' }
    if ($Verify) {
        & (Join-Path $venv $python) -m pytest -q tests
        if ($LASTEXITCODE -ne 0) { throw 'Synthetic acceptance failed' }
    }
    Write-Output "Ready at $entry"
} finally {
    $env:UV_PROJECT_ENVIRONMENT = $oldEnv
    $env:PYTHONPYCACHEPREFIX = $oldCache
    Pop-Location
}
