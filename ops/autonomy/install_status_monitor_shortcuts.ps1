[CmdletBinding()]
param(
    [string]$RepositoryRoot = "",
    [switch]$SkipStartup
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if (-not $RepositoryRoot) {
    $RepositoryRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
}
else {
    $RepositoryRoot = (Resolve-Path -LiteralPath $RepositoryRoot).Path
}

$pythonw = Join-Path $RepositoryRoot ".venv\Scripts\pythonw.exe"
$stateRoot = Join-Path $RepositoryRoot "runtime"
if (-not (Test-Path -LiteralPath $pythonw -PathType Leaf)) {
    throw "The project Python windowed launcher is unavailable."
}
if (-not (Test-Path -LiteralPath $stateRoot -PathType Container)) {
    throw "The bot runtime directory is unavailable."
}

$desktop = [Environment]::GetFolderPath("Desktop")
$startup = [Environment]::GetFolderPath("Startup")
if (-not (Test-Path -LiteralPath $desktop -PathType Container)) {
    throw "The Windows desktop directory is unavailable."
}
if (-not $SkipStartup -and -not (Test-Path -LiteralPath $startup -PathType Container)) {
    throw "The Windows Startup directory is unavailable."
}

function Set-StatusShortcut {
    param(
        [Parameter(Mandatory = $true)][string]$ShortcutPath,
        [Parameter(Mandatory = $true)][bool]$StartMinimized
    )

    $arguments = "-m alpaca_bot.status_monitor --state-root `"$stateRoot`""
    if ($StartMinimized) {
        $arguments += " --start-minimized"
    }
    $shell = New-Object -ComObject WScript.Shell
    try {
        $shortcut = $shell.CreateShortcut($ShortcutPath)
        $shortcut.TargetPath = $pythonw
        $shortcut.Arguments = $arguments
        $shortcut.WorkingDirectory = $RepositoryRoot
        $shortcut.Description = "Read-only health monitor for the Alpaca paper bot"
        $shortcut.IconLocation = "$pythonw,0"
        $shortcut.WindowStyle = 1
        $shortcut.Save()
    }
    finally {
        [System.Runtime.InteropServices.Marshal]::FinalReleaseComObject($shell) |
            Out-Null
    }
}

$desktopShortcut = Join-Path $desktop "Alpaca Bot Status.lnk"
Set-StatusShortcut -ShortcutPath $desktopShortcut -StartMinimized $false

$startupShortcut = $null
if (-not $SkipStartup) {
    $startupShortcut = Join-Path $startup "Alpaca Bot Status.lnk"
    Set-StatusShortcut -ShortcutPath $startupShortcut -StartMinimized $true
}

[ordered]@{
    status = "STATUS_MONITOR_SHORTCUTS_INSTALLED"
    desktop_shortcut = $desktopShortcut
    startup_shortcut = $startupShortcut
    starts_minimized_at_login = -not $SkipStartup
    paper_only = $true
    order_controls = $false
} | ConvertTo-Json -Compress
