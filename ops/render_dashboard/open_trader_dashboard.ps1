<#
.SYNOPSIS
    Open the paper trader's read-only status page from the Render worker.

.DESCRIPTION
    Forwards 127.0.0.1:18765 on this computer to 127.0.0.1:8765 inside the
    Render worker over SSH (no remote command is run) and opens the page in
    the browser. Press Ctrl+C to close the tunnel.
#>

[CmdletBinding()]
param([switch]$NoBrowser)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RenderHost = "ssh.oregon.render.com"
$RenderService = "srv-da7fcr2d0e5s73edq0p0"
$LocalPort = 18765

$ssh = Get-Command ssh.exe -ErrorAction Stop
$tunnel = Start-Process -FilePath $ssh.Source -PassThru -NoNewWindow -ArgumentList @(
    "-N", "-T", "-o", "ExitOnForwardFailure=yes", "-o", "ServerAliveInterval=30",
    "-L", "127.0.0.1:${LocalPort}:127.0.0.1:8765", "$RenderService@$RenderHost"
)
try {
    Start-Sleep -Seconds 3
    if (-not $NoBrowser) { Start-Process "http://127.0.0.1:$LocalPort/" }
    Write-Host "Paper trader dashboard: http://127.0.0.1:$LocalPort/  (Ctrl+C to stop)"
    Wait-Process -Id $tunnel.Id
}
finally {
    if (-not $tunnel.HasExited) { Stop-Process -Id $tunnel.Id -Force }
}
