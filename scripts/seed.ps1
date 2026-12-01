<#
.SYNOPSIS
  Publishes synthetic transactions so the windowed features have something to aggregate.
.EXAMPLE
  .\scripts\seed.ps1 -Count 60 -Users 3
#>
param(
    [int]$Count = 30,
    [int]$Users = 3,
    [string]$BaseUrl = "http://localhost:8080"
)

$ErrorActionPreference = "Stop"
$currencies = @("USD", "EUR", "GBP", "INR")
$ok = 0
$failed = 0

Write-Host "Seeding $Count transactions across $Users users -> $BaseUrl" -ForegroundColor Cyan

for ($i = 1; $i -le $Count; $i++) {
    $userId = "user-{0}" -f (($i % $Users) + 1)
    $body = @{
        txnId     = [guid]::NewGuid().ToString()
        userId    = $userId
        # Cents in [1000, 500000) -> 10.00 to 4999.99. A bare Get-Random returns up to
        # Int32.MaxValue, which made every amount meaningless.
        amount    = [math]::Round((Get-Random -Minimum 1000 -Maximum 500000) / 100, 2)
        currency  = $currencies[(Get-Random -Maximum $currencies.Count)]
        timestamp = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
    } | ConvertTo-Json -Compress

    try {
        $response = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/transactions" `
            -ContentType "application/json" -Body $body
        $ok++
        if ($i % 10 -eq 0) {
            Write-Host ("  {0,3}/{1}  {2} -> partition {3} offset {4}" -f `
                $i, $Count, $response.userId, $response.partition, $response.offset)
        }
    }
    catch {
        $failed++
        # Invoke-RestMethod hides the response body on error; ErrorDetails has the real message.
        Write-Warning ("  {0,3}/{1}  FAILED: {2}" -f $i, $Count, $_.ErrorDetails.Message)
    }

    Start-Sleep -Milliseconds 120
}

Write-Host ""
Write-Host "Seeded: $ok acknowledged, $failed failed" -ForegroundColor $(if ($failed -eq 0) { "Green" } else { "Yellow" })
Write-Host "Now read them back:  curl.exe $BaseUrl/api/features/user-1" -ForegroundColor Gray
