# Real TCP end-to-end smoke for cmd/server (needs loopback socket permission).
# Produces observations/http-smoke.txt. Exit code != 0 on any failed check.
# Usage: powershell -ExecutionPolicy Bypass -File scripts\smoke-http.ps1
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)
$root = (Get-Location).Path

$smoke = Join-Path $root '.smoke'
New-Item -ItemType Directory -Force $smoke | Out-Null
$obs = Join-Path $root 'observations'
New-Item -ItemType Directory -Force $obs | Out-Null
$report = Join-Path $obs 'http-smoke.txt'
$exe = Join-Path $smoke 'ticketpager-server.exe'
$data = Join-Path $smoke 'state'
$logOut = Join-Path $smoke 'server.out.log'
$logErr = Join-Path $smoke 'server.err.log'

function Log($msg) {
    $line = "[smoke $(Get-Date -Format HH:mm:ss)] $msg"
    Write-Host $line
    Add-Content -Path $report -Value $line -Encoding utf8
}

Set-Content -Path $report -Value "HTTP smoke run $(Get-Date -Format o)" -Encoding utf8

Log 'building cmd/server ...'
go build -o $exe ./cmd/server
if ($LASTEXITCODE -ne 0) { throw 'go build failed' }

$addr = '127.0.0.1:18080'
$base = "http://$addr"
$proc = $null

function Send-Json($method, $path, $obj) {
    $json = if ($null -ne $obj) { ($obj | ConvertTo-Json -Compress -Depth 5) } else { $null }
    $bytes = if ($null -ne $json) { [System.Text.Encoding]::UTF8.GetBytes($json) } else { $null }
    return Invoke-WebRequest -UseBasicParsing -Method $method -Uri "$base$path" `
        -ContentType 'application/json; charset=utf-8' -Body $bytes -TimeoutSec 15
}

function Error-Status($err) {
    if ($err.Exception.Response) { return [int]$err.Exception.Response.StatusCode }
    return 0
}

function Error-Body($err) {
    try {
        $resp = $err.Exception.Response
        $stream = $resp.GetResponseStream()
        $reader = New-Object System.IO.StreamReader($stream)
        $txt = $reader.ReadToEnd()
        $reader.Close()
        return $txt
    } catch { return '<no body>' }
}

try {
    Log "starting server: $exe -addr $addr -data $data -retain 6"
    $proc = Start-Process -FilePath $exe `
        -ArgumentList @('-addr', $addr, '-data', $data, '-retain', '6') `
        -WorkingDirectory $root -RedirectStandardOutput $logOut -RedirectStandardError $logErr `
        -PassThru -WindowStyle Hidden

    $ready = $false
    for ($i = 0; $i -lt 80; $i++) {
        Start-Sleep -Milliseconds 250
        try {
            $h = Invoke-RestMethod "$base/healthz" -TimeoutSec 2
            if ($h.status -eq 'ok') { $ready = $true; break }
        } catch { }
        if ($proc.HasExited) { throw "server exited early; stderr:`n$(Get-Content $logErr -Raw -ErrorAction SilentlyContinue)" }
    }
    if (-not $ready) { throw "server not ready; stderr:`n$(Get-Content $logErr -Raw -ErrorAction SilentlyContinue)" }
    Log 'PASS healthz'

    $t1 = 1761984000000  # 2025-11-01T12:00:00Z
    $bodies = @(
        @{ id = 'J-1'; kind = 'return'; status = 'open'; customer = '张三'; reason = '尺码不符'; amount_cent = 1999; updated_at_unix_milli = $t1; created_at_unix_milli = $t1 },
        @{ id = 'J-2'; kind = 'return'; status = 'open'; customer = '李四'; reason = '同时间戳并列'; amount_cent = 2999; updated_at_unix_milli = $t1; created_at_unix_milli = $t1 },
        @{ id = 'J-3'; kind = 'exchange'; status = 'open'; customer = '王五'; reason = '发错商品'; amount_cent = 3999; updated_at_unix_milli = ($t1 - 3600000); created_at_unix_milli = ($t1 - 3600000) }
    )
    foreach ($b in $bodies) {
        $r = Send-Json 'POST' '/api/v1/tickets' $b
        if ($r.StatusCode -ne 201) { throw "create $($b.id) status $($r.StatusCode): $($r.Content)" }
    }
    Log 'PASS create J-1/J-2/J-3 (J-1/J-2 same timestamp)'

    $r = Send-Json 'GET' '/api/v1/tickets?status=open&page_size=1' $null
    $page1 = $r.Content | ConvertFrom-Json
    if ($page1.items[0].id -ne 'J-1') { throw "first page id = $($page1.items[0].id), want J-1" }
    $cursor = [uri]::EscapeDataString($page1.next_cursor)
    Log "PASS first page -> [$($page1.items[0].id)] snapshot v$($page1.snapshot_version) scanned=$($page1.scan.entries_examined)"

    $rA = Send-Json 'GET' "/api/v1/tickets?cursor=$cursor" $null
    $rB = Send-Json 'GET' "/api/v1/tickets?cursor=$cursor" $null
    if ($rA.Content -ne $rB.Content) { throw 'same cursor twice returned different bodies' }
    $page2 = $rA.Content | ConvertFrom-Json
    if ($page2.items[0].id -ne 'J-2') { throw "cursor page id = $($page2.items[0].id), want J-2" }
    Log "PASS same cursor twice byte-identical; cursor page -> [$($page2.items[0].id)] scanned=$($page2.scan.entries_examined)"

    $r = Send-Json 'PATCH' '/api/v1/tickets/J-3' @{ status = 'closed' }
    if ($r.StatusCode -ne 200) { throw "patch J-3: $($r.StatusCode)" }
    Log 'PASS PATCH J-3 -> closed (UpdatedAt re-stamped)'

    $r = Send-Json 'DELETE' '/api/v1/tickets/J-2' $null
    if ($r.StatusCode -ne 200) { throw "delete J-2: $($r.StatusCode)" }
    Log 'PASS DELETE J-2 (new logical version)'

    try { Send-Json 'GET' '/api/v1/tickets/J-2' $null | Out-Null; throw 'GET deleted J-2 should 404' }
    catch {
        $code = Error-Status $_.Exception
        if ($code -ne 404) { throw "GET deleted J-2 status=$code want 404" }
        Log 'PASS GET deleted J-2 -> 404 NOT_FOUND'
    }

    # Restart the server against the same workspace directory.
    Log 'stopping server for restart ...'
    Stop-Process -Id $proc.Id -Force -Confirm:$false
    $proc.WaitForExit(5000) | Out-Null
    $proc = Start-Process -FilePath $exe `
        -ArgumentList @('-addr', $addr, '-data', $data, '-retain', '6') `
        -WorkingDirectory $root -RedirectStandardOutput $logOut -RedirectStandardError $logErr `
        -PassThru -WindowStyle Hidden
    $ready = $false
    for ($i = 0; $i -lt 80; $i++) {
        Start-Sleep -Milliseconds 250
        try { $h = Invoke-RestMethod "$base/healthz" -TimeoutSec 2; if ($h.status -eq 'ok') { $ready = $true; break } } catch { }
        if ($proc.HasExited) { throw "restarted server exited; stderr:`n$(Get-Content $logErr -Raw)" }
    }
    if (-not $ready) { throw 'restarted server not ready' }
    Log 'PASS server restarted from local-state files'

    # The v3 cursor must still resume the frozen view: boundary J-1 -> page [J-2] (old row).
    $r = Send-Json 'GET' "/api/v1/tickets?cursor=$cursor" $null
    $resume = $r.Content | ConvertFrom-Json
    if ($resume.items[0].id -ne 'J-2' -or $resume.items[0].customer -ne '李四') {
        throw "resume after restart wrong: $($r.Content)"
    }
    Log "PASS resume v3 cursor after restart -> old J-2 row (customer=$($resume.items[0].customer))"

    # Add traffic to cross the K=6 window, compact, then the old cursor must be 410.
    for ($i = 1; $i -le 8; $i++) {
        $id = "T-$('{0:D3}' -f $i)"
        $ts = $t1 + 1000000 + $i * 1000
        Send-Json 'POST' '/api/v1/tickets' @{ id = $id; status = 'open'; customer = "traffic$i"; updated_at_unix_milli = $ts; created_at_unix_milli = $ts } | Out-Null
    }
    $r = Send-Json 'POST' '/api/v1/admin/compact' $null
    Log "compact -> $($r.Content)"
    try {
        Send-Json 'GET' "/api/v1/tickets?cursor=$cursor" $null | Out-Null
        throw 'old cursor should be expired (410)'
    } catch {
        $code = Error-Status $_.Exception
        $body = Error-Body $_.Exception
        if ($code -ne 410 -or $body -notmatch 'CURSOR_EXPIRED') {
            throw "expected 410 CURSOR_EXPIRED, got status=$code body=$body"
        }
        Log "PASS old cursor after compaction -> 410 CURSOR_EXPIRED ($($body.Trim()))"
    }

    $stats = Invoke-RestMethod "$base/api/v1/admin/stats" -TimeoutSec 10
    Log "PASS stats: version=v$($stats.version) oldest=v$($stats.oldest_version) live=$($stats.live_tickets) index_entries=$($stats.index_entries)"

    Log 'ALL HTTP SMOKE CHECKS PASSED'
    Write-Host "report: $report"
}
finally {
    if ($proc -and -not $proc.HasExited) {
        Log 'stopping server ...'
        Stop-Process -Id $proc.Id -Force -Confirm:$false -ErrorAction SilentlyContinue
    }
}
