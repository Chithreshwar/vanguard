<#
.SYNOPSIS
  Runs the whole verification loop unattended and writes every result to .\logs\.
.DESCRIPTION
  One command does: containers up -> build -> start app -> wait for health -> seed
  transactions -> read features back -> capture metrics -> stop app.

  Everything lands in .\logs\ as plain text. Nothing needs to be copied into chat;
  Claude reads those files directly from the connected folder.

  Safe to re-run. Does NOT wipe Kafka data — use reset-stack.ps1 for that.
.EXAMPLE
  .\scripts\verify.ps1
  .\scripts\verify.ps1 -SkipBuild -Count 60
#>
param(
    [int]$Count = 40,
    [int]$Users = 3,
    [switch]$SkipBuild,
    [switch]$KeepRunning,
    [string]$BaseUrl = "http://localhost:8080"
)

$repoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $repoRoot

$logDir = Join-Path $repoRoot "logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null
Get-ChildItem $logDir -File -ErrorAction SilentlyContinue | Remove-Item -Force

$summary = [System.Collections.Generic.List[string]]::new()
function Note([string]$line) {
    $stamped = "{0}  {1}" -f (Get-Date -Format "HH:mm:ss"), $line
    $summary.Add($stamped)
    Write-Host $stamped
}
function Save([string]$name, [string]$content) {
    Set-Content -Path (Join-Path $logDir $name) -Value $content -Encoding UTF8
}

Note "=== Vanguard verify run ==="
Note "repo: $repoRoot"

# ---------------------------------------------------------------- 1. containers
Note "[1/6] Starting containers"
docker compose up -d *> (Join-Path $logDir "docker-up.log")
Note "      docker compose up exit=$LASTEXITCODE"

Start-Sleep -Seconds 5
$composePs = (docker compose ps 2>&1 | Out-String)
Save "docker-ps.log" $composePs

foreach ($svc in @("kafka", "schema-registry", "redis")) {
    $svcLog = (docker compose logs --tail 40 $svc 2>&1 | Out-String)
    Save "container-$svc.log" $svcLog
}

Note "[1/6] Waiting for Schema Registry"
$srReady = $false
for ($i = 0; $i -lt 40; $i++) {
    try { Invoke-RestMethod -Uri "http://localhost:8081/subjects" -TimeoutSec 2 | Out-Null; $srReady = $true; break }
    catch { Start-Sleep -Seconds 3 }
}
Note "      schema registry ready=$srReady"

try {
    $redisPing = (docker exec vanguard-redis redis-cli ping 2>&1 | Out-String).Trim()
} catch { $redisPing = "ERROR: $($_.Exception.Message)" }
Note "      redis ping=$redisPing"

# -------------------------------------------------------------------- 2. build
$jar = $null
if ($SkipBuild) {
    Note "[2/6] Build skipped"
} else {
    Note "[2/6] Building (mvn clean package -DskipTests)"
    mvn clean package -DskipTests *> (Join-Path $logDir "build.log")
    $buildExit = $LASTEXITCODE
    Note "      build exit=$buildExit"
    if ($buildExit -ne 0) {
        Note "BUILD FAILED - stopping. See logs\build.log"
        Save "summary.txt" ($summary -join "`n")
        exit 1
    }
}

$jar = Get-ChildItem ".\target\*.jar" -ErrorAction SilentlyContinue |
        Where-Object { $_.Name -notlike "*sources*" -and $_.Name -notlike "*javadoc*" } |
        Select-Object -First 1
if (-not $jar) {
    Note "No runnable jar in .\target - run without -SkipBuild"
    Save "summary.txt" ($summary -join "`n")
    exit 1
}
Note "      jar=$($jar.Name)"

# ---------------------------------------------------------------- 3. start app
Note "[3/6] Starting application"
$appOut = Join-Path $logDir "app.log"
$appErr = Join-Path $logDir "app-stderr.log"
$app = Start-Process -FilePath "java" `
    -ArgumentList @("-jar", $jar.FullName) `
    -RedirectStandardOutput $appOut -RedirectStandardError $appErr `
    -PassThru -NoNewWindow

$healthy = $false
$health = $null
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Seconds 2
    if ($app.HasExited) { Note "      app exited early with code $($app.ExitCode)"; break }
    try {
        $health = Invoke-RestMethod -Uri "$BaseUrl/actuator/health" -TimeoutSec 2
        if ($health.status -eq "UP") { $healthy = $true; break }
    } catch { }
}
Note "      healthy=$healthy"
if ($health) { Save "health.json" ($health | ConvertTo-Json -Depth 6) }

if (-not $healthy) {
    Note "APP DID NOT BECOME HEALTHY - see logs\app.log"
    if (-not $app.HasExited -and -not $KeepRunning) { Stop-Process -Id $app.Id -Force }
    Save "summary.txt" ($summary -join "`n")
    exit 1
}

# ---------------------------------------------------------------------- 4. seed
Note "[4/6] Seeding $Count transactions across $Users users"
try {
    & (Join-Path $PSScriptRoot "seed.ps1") -Count $Count -Users $Users -BaseUrl $BaseUrl `
        *> (Join-Path $logDir "seed.log")
    Note "      seed exit=$LASTEXITCODE"
} catch {
    Note "      seed threw: $($_.Exception.Message)"
}

Note "      waiting 8s for the topology to emit and the writer to persist"
Start-Sleep -Seconds 8

# ------------------------------------------------------------------ 5. read back
Note "[5/6] Reading features back"
$readOut = [System.Collections.Generic.List[string]]::new()
for ($u = 1; $u -le $Users; $u++) {
    $userId = "user-$u"
    try {
        $vector = Invoke-RestMethod -Uri "$BaseUrl/api/features/$userId" -TimeoutSec 5
        $json = $vector | ConvertTo-Json -Depth 8
        $readOut.Add("### $userId")
        $readOut.Add($json)
        Note "      $userId -> $($vector.featureCount) features"
    } catch {
        $readOut.Add("### $userId FAILED")
        $readOut.Add([string]$_.ErrorDetails.Message)
        Note "      $userId -> FAILED: $($_.ErrorDetails.Message)"
    }
}
# A user that was never seeded must come back 404, not an empty 200.
try {
    Invoke-RestMethod -Uri "$BaseUrl/api/features/nobody-here" -TimeoutSec 5 | Out-Null
    $readOut.Add("### unknown-user: returned 200 (EXPECTED 404)")
    Note "      unknown user -> 200 (expected 404)"
} catch {
    $readOut.Add("### unknown-user: " + [string]$_.ErrorDetails.Message)
    Note "      unknown user -> 404 as expected"
}
Save "features.log" ($readOut -join "`n")

# Redis ground truth, independent of the API
try {
    $keys = (docker exec vanguard-redis redis-cli --scan --pattern "features:user:*" 2>&1 | Out-String)
    $hash = (docker exec vanguard-redis redis-cli hgetall "features:user:user-1" 2>&1 | Out-String)
    Save "redis-state.log" ("### keys`n$keys`n### hgetall features:user:user-1`n$hash")
    Note "      redis keys captured"
} catch { Note "      redis inspect failed: $($_.Exception.Message)" }

# -------------------------------------------------------------------- 6. metrics
Note "[6/6] Capturing metrics"
foreach ($m in @("vanguard.feature.read", "vanguard.features.written", "vanguard.feature.freshness.seconds", "vanguard.dlq.records")) {
    try {
        $metric = Invoke-RestMethod -Uri "$BaseUrl/actuator/metrics/$m" -TimeoutSec 5
        Save "metric-$m.json" ($metric | ConvertTo-Json -Depth 6)
    } catch {
        Save "metric-$m.json" "FAILED: $($_.ErrorDetails.Message)"
    }
}
try {
    $prom = Invoke-WebRequest -Uri "$BaseUrl/actuator/prometheus" -TimeoutSec 5
    $lines = ($prom.Content -split "`n" | Where-Object { $_ -like "*vanguard*" }) -join "`n"
    Save "prometheus-vanguard.log" $lines
    Note "      prometheus scrape captured"
} catch { Note "      prometheus endpoint failed: $($_.ErrorDetails.Message)" }

# Topology description is the single most useful artefact for reasoning about the stream.
$appLogText = Get-Content $appOut -Raw -ErrorAction SilentlyContinue
if ($appLogText) {
    $streamLines = ($appLogText -split "`n" | Where-Object {
        $_ -match "Kafka Streams|Topology|state .* ->|vanguard-features|DLQ|poison"
    }) -join "`n"
    Save "streams-lifecycle.log" $streamLines
}

# ------------------------------------------------------------------- teardown
if ($KeepRunning) {
    Note "App left running (pid $($app.Id)). Stop it with: Stop-Process -Id $($app.Id)"
} else {
    Note "Stopping application (pid $($app.Id))"
    try { Stop-Process -Id $app.Id -Force -ErrorAction Stop } catch { }
}

Note "=== done; logs in $logDir ==="
Save "summary.txt" ($summary -join "`n")

Write-Host ""
Write-Host "Wrote $(((Get-ChildItem $logDir -File).Count)) files to .\logs\" -ForegroundColor Green
Write-Host "Tell Claude: 'verify run done' - it reads the logs itself." -ForegroundColor Cyan
