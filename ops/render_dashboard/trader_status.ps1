<#
.SYNOPSIS
    Print the paper trader's current status (and optionally the latest nightly report).

.EXAMPLE
    .\ops\render_dashboard\trader_status.ps1
    .\ops\render_dashboard\trader_status.ps1 -Report
    .\ops\render_dashboard\trader_status.ps1 -Log 50
#>

[CmdletBinding()]
param([switch]$Report, [int]$Log = 0)

$ErrorActionPreference = "Stop"
$target = "srv-da7fcr2d0e5s73edq0p0@ssh.oregon.render.com"
$state = "/var/lib/aab4/private/trader"

$remote = "cat $state/status.json"
if ($Report) { $remote += "; echo; echo ======; cat $state/reports/latest.md" }
if ($Log -gt 0) { $remote += "; echo; echo ======; tail -n $Log $state/logs/trader.log" }
ssh -o BatchMode=yes $target $remote
