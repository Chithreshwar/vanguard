<#
.SYNOPSIS
  Measures client-observed latency of the feature-read endpoint and prints percentiles.
.DESCRIPTION
  This is the client-side view, so it includes HTTP and PowerShell overhead and will read
  higher than the server-side Micrometer histogram at /actuator/prometheus. Compare the two:
  the gap is your transport cost.
.EXAMPLE
  .\scripts\load-test.ps1 -Requests 500 -UserId user-1
#>
param(
    [int]$Requests = 300,
    [string]$UserId = "user-1",
    [int]$WarmUp = 25,
    [string]$BaseUrl = "http://localhost:8080"
)

$ErrorActionPreference = "Stop"
$uri = "$BaseUrl/api/features/$UserId"

Write-Host "Warming up ($WarmUp requests)..." -ForegroundColor Gray
for ($i = 0; $i -lt $WarmUp; $i++) {
    try { Invoke-RestMethod -Uri $uri -TimeoutSec 5 | Out-Null } catch { }
}

Write-Host "Measuring $Requests requests against $uri" -ForegroundColor Cyan
$samples = [System.Collections.Generic.List[double]]::new()
$errors = 0
$watch = [System.Diagnostics.Stopwatch]::new()

for ($i = 0; $i -lt $Requests; $i++) {
    $watch.Restart()
    try {
        Invoke-RestMethod -Uri $uri -TimeoutSec 5 | Out-Null
        $watch.Stop()
        $samples.Add($watch.Elapsed.TotalMilliseconds)
    }
    catch {
        $watch.Stop()
        $errors++
    }
}

if ($samples.Count -eq 0) {
    Write-Error "No successful responses. Is the app running and has user '$UserId' been seeded?"
    exit 1
}

$sorted = $samples.ToArray()
[Array]::Sort($sorted)
function Pct([double[]]$data, [double]$p) {
    $idx = [math]::Ceiling(($p / 100.0) * $data.Length) - 1
    if ($idx -lt 0) { $idx = 0 }
    return [math]::Round($data[$idx], 3)
}

Write-Host ""
Write-Host "=== Feature read latency (client-observed, ms) ===" -ForegroundColor Cyan
Write-Host ("  samples : {0}  (errors: {1})" -f $sorted.Length, $errors)
Write-Host ("  min     : {0}" -f [math]::Round($sorted[0], 3))
Write-Host ("  p50     : {0}" -f (Pct $sorted 50))
Write-Host ("  p95     : {0}" -f (Pct $sorted 95))
Write-Host ("  p99     : {0}" -f (Pct $sorted 99))
Write-Host ("  max     : {0}" -f [math]::Round($sorted[-1], 3))
Write-Host ("  mean    : {0}" -f [math]::Round(($sorted | Measure-Object -Average).Average, 3))
Write-Host ""
Write-Host "Server-side histogram (excludes HTTP overhead):" -ForegroundColor Gray
Write-Host "  curl.exe -s $BaseUrl/actuator/metrics/vanguard.feature.read" -ForegroundColor Gray
