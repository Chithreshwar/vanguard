<#
.SYNOPSIS
  Wipes the local stack back to a clean slate: topics, schemas, Redis and Streams state.
.DESCRIPTION
  Needed when the keying or partitioning of a topic changes. transactions.raw was originally
  keyed by txnId and auto-created with one partition; the topology now relies on it being
  keyed by userId across three partitions. Mixing the two produces per-user aggregates that
  are silently wrong, so the old data has to go rather than be migrated.

  Destroys all local Kafka data, all registered schemas and all cached features.
.EXAMPLE
  .\scripts\reset-stack.ps1
#>
param([switch]$Force)

$ErrorActionPreference = "Stop"

if (-not $Force) {
    Write-Host "This deletes all local Kafka data, schemas, Redis keys and Streams state." -ForegroundColor Yellow
    $answer = Read-Host "Type 'yes' to continue"
    if ($answer -ne "yes") { Write-Host "Aborted."; exit 0 }
}

Write-Host "Stopping containers and removing volumes..." -ForegroundColor Cyan
docker compose down -v

Write-Host "Clearing local Kafka Streams state (RocksDB)..." -ForegroundColor Cyan
if (Test-Path ".\target\kafka-streams") {
    Remove-Item -Recurse -Force ".\target\kafka-streams"
}

Write-Host "Starting containers..." -ForegroundColor Cyan
docker compose up -d

Write-Host "Waiting for Schema Registry to become healthy..." -ForegroundColor Cyan
$ready = $false
for ($i = 0; $i -lt 40; $i++) {
    try {
        Invoke-RestMethod -Uri "http://localhost:8081/subjects" -TimeoutSec 2 | Out-Null
        $ready = $true
        break
    }
    catch { Start-Sleep -Seconds 3 }
}

if (-not $ready) {
    Write-Warning "Schema Registry did not come up in time. Check: docker compose logs schema-registry"
    exit 1
}

Write-Host ""
Write-Host "Stack is clean and up." -ForegroundColor Green
Write-Host "Topics and schemas are recreated by the app on next start (KafkaTopicsConfig + Avro serializers)."
Write-Host "Next:  mvn spring-boot:run     then    .\scripts\seed.ps1" -ForegroundColor Gray
