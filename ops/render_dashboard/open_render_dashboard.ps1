<#
.SYNOPSIS
    Start the loopback Render dashboard companion and its pinned SSH tunnel.

.DESCRIPTION
    Render keeps the paid background worker private.  This wrapper starts the
    local operator companion on 127.0.0.1:8765, pins the official Render
    Oregon SSH host key, forwards only 127.0.0.1:18765 on this workstation to
    127.0.0.1:8765 inside the named Render worker, and opens the local browser
    page.  SSH is invoked with -N/-T, so this script cannot run an arbitrary
    remote command.  Close the script or press Ctrl+C to stop the companion
    and tunnel.

    The local companion is the only process with draft-decision controls.  It
    requires a clean development checkout and records immutable owner consent;
    it does not execute a draft, modify source, push, or deploy.
#>

[CmdletBinding()]
param(
    [switch]$NoBrowser
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$LocalHost = "127.0.0.1"
$LocalPort = 8765
$TunnelPort = 18765
$RenderHost = "ssh.oregon.render.com"
$RenderService = "srv-da7fcr2d0e5s73edq0p0"
$ExpectedHostFingerprint = "SHA256:KkZPgnApmttFYSkdJsCi7B01sgZPMI6kY53MDbbanGM"
$PinnedHostKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFON8eay2FgHDBIVOLxWn/AWnsDJhCVvlY1igWEFoLD2"

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$StateRoot = Join-Path $RepoRoot "runtime"
$Companion = Join-Path $RepoRoot "tools\render_operator_dashboard.py"
$Identity = Join-Path $env:USERPROFILE ".ssh\id_ed25519"

if (-not (Test-Path -LiteralPath $Companion -PathType Leaf)) {
    throw "render operator companion is missing"
}
if (-not (Test-Path -LiteralPath $Identity -PathType Leaf)) {
    throw "the existing Windows SSH identity was not found at the expected path"
}

$SshCommand = Get-Command ssh.exe -ErrorAction SilentlyContinue
$KeygenCommand = Get-Command ssh-keygen.exe -ErrorAction SilentlyContinue
if ($null -eq $SshCommand -or $null -eq $KeygenCommand) {
    throw "OpenSSH client and ssh-keygen are required"
}
$PythonCommand = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $PythonCommand -PathType Leaf)) {
    $PythonCommand = (Get-Command python.exe -ErrorAction Stop).Source
}

$TempRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("aab4-render-ssh-" + [guid]::NewGuid().ToString("N"))
$PinnedKnownHosts = Join-Path $TempRoot "known_hosts"
$CompanionProcess = $null
$TunnelProcess = $null

try {
    New-Item -ItemType Directory -Path $TempRoot -Force | Out-Null
    # Write only the exact official key to the temporary known-hosts file.
    # Global user entries are excluded below, so a stale or substituted key
    # cannot satisfy this connection.
    Set-Content -LiteralPath $PinnedKnownHosts -Value ("{0} {1}" -f $RenderHost, $PinnedHostKey) -Encoding ascii -NoNewline
    $fingerprintLine = & $KeygenCommand.Source -lf $PinnedKnownHosts -E sha256 2>$null
    if (-not ($fingerprintLine -match [regex]::Escape($ExpectedHostFingerprint))) {
        throw "the pinned Render Oregon host key fingerprint is not the expected value"
    }

    $CompanionArguments = @(
        "-I", "-B", $Companion,
        "--repository-root", $RepoRoot,
        "--state-root", $StateRoot,
        "--remote-port", [string]$TunnelPort,
        "--host", $LocalHost,
        "--port", [string]$LocalPort
    )
    $CompanionProcess = Start-Process -FilePath $PythonCommand -ArgumentList $CompanionArguments -WorkingDirectory $RepoRoot -WindowStyle Hidden -PassThru

    $SshArguments = @(
        "-F", "NUL",
        "-N", "-T",
        "-o", "BatchMode=yes",
        "-o", "ExitOnForwardFailure=yes",
        "-o", "ConnectTimeout=10",
        "-o", "ServerAliveInterval=30",
        "-o", "ServerAliveCountMax=3",
        "-o", "StrictHostKeyChecking=yes",
        "-o", "HostKeyAlgorithms=ssh-ed25519",
        "-o", ("UserKnownHostsFile={0}" -f $PinnedKnownHosts),
        "-o", "GlobalKnownHostsFile=NUL",
        "-i", $Identity,
        "-L", ("{0}:{1}:{0}:8765" -f $LocalHost, $TunnelPort),
        ("{0}@{1}" -f $RenderService, $RenderHost)
    )
    # No command follows the destination.  -N/-T makes this a forwarding-only
    # session and ExitOnForwardFailure prevents a false healthy browser page.
    $TunnelProcess = Start-Process -FilePath $SshCommand.Source -ArgumentList $SshArguments -WindowStyle Hidden -PassThru

    $Ready = $false
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        if ($TunnelProcess.HasExited -or $CompanionProcess.HasExited) {
            throw "the Render dashboard companion or tunnel exited during startup"
        }
        try {
            $probe = Test-NetConnection -ComputerName $LocalHost -Port $LocalPort -InformationLevel Quiet -WarningAction SilentlyContinue
            if ($probe) {
                $Ready = $true
                break
            }
        } catch {
            # The next bounded probe is the recovery path during process start.
        }
        Start-Sleep -Milliseconds 500
    }
    if (-not $Ready) {
        throw "the local Render dashboard companion did not become ready"
    }
    if (-not $NoBrowser) {
        Start-Process ("http://{0}:{1}/" -f $LocalHost, $LocalPort) | Out-Null
    }
    Write-Host ("Render dashboard ready at http://{0}:{1}/ (SSH tunnel 127.0.0.1:{2}; Ctrl+C to stop)" -f $LocalHost, $LocalPort, $TunnelPort)
    while (-not $TunnelProcess.HasExited -and -not $CompanionProcess.HasExited) {
        Start-Sleep -Seconds 2
    }
    if ($TunnelProcess.HasExited) {
        throw "the Render SSH tunnel stopped; the dashboard was stopped"
    }
    throw "the local dashboard companion stopped; the tunnel was stopped"
}
finally {
    if ($null -ne $TunnelProcess -and -not $TunnelProcess.HasExited) {
        Stop-Process -Id $TunnelProcess.Id -Force -ErrorAction SilentlyContinue
    }
    if ($null -ne $CompanionProcess -and -not $CompanionProcess.HasExited) {
        Stop-Process -Id $CompanionProcess.Id -Force -ErrorAction SilentlyContinue
    }
    if (Test-Path -LiteralPath $TempRoot) {
        Remove-Item -LiteralPath $TempRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
}
