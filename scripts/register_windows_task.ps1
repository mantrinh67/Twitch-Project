param(
    [string]$TaskName = "TwitchBronzeIngestion",
    [string]$PythonExe = "",
    [ValidateSet("fast", "full")]
    [string]$Mode = "fast",
    [int]$IntervalHours = 4,
    [string]$StartTime = "00:00",
    [switch]$NoCsv,
    [switch]$Unregister,
    [switch]$DryRun
)

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot

if ($Unregister) {
    if ($DryRun) {
        Write-Host "[DryRun] schtasks /Delete /TN `"$TaskName`" /F"
        exit 0
    }
    schtasks /Delete /TN $TaskName /F
    Write-Host "Removed scheduled task '$TaskName'."
    exit 0
}

if ([string]::IsNullOrWhiteSpace($PythonExe)) {
    $cmd = Get-Command python -ErrorAction Stop
    $PythonExe = $cmd.Source
}

$ExtraFlags = " --mode $Mode"
if ($NoCsv) { $ExtraFlags += " --no-csv" }
$IntervalMinutes = $IntervalHours * 60
$TaskCommand = "cmd.exe /c `"cd /d `"$ProjectRoot`" && `"$PythonExe`" -m src.ingestion.run_ingestion$ExtraFlags`""

Write-Host "Project Root    : $ProjectRoot"
Write-Host "Python Exe      : $PythonExe"
Write-Host "Pipeline Mode   : $Mode"
Write-Host "Schedule        : Every $IntervalHours hour(s) ($IntervalMinutes min) starting at $StartTime"
Write-Host "Command         : $TaskCommand"

if ($DryRun) {
    Write-Host "[DryRun] Skipping schtasks registration."
    exit 0
}

schtasks /Create /SC MINUTE /MO $IntervalMinutes /ST $StartTime /TN $TaskName /TR $TaskCommand /F
Write-Host "Successfully registered Windows Scheduled Task '$TaskName' (mode=$Mode)."
