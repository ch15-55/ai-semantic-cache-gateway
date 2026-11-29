# Process-level HTTP check for the opt-in live_fanout candidate.
# Builds current source into the OS temp directory, starts one real Mock HTTP
# server plus the gateway, and writes only synthetic-test timings/statuses.
param(
    [string]$GoBin = $env:MAAS_GATEWAY_GO_BIN,
    [string]$ConfigPath = ''
)

$ErrorActionPreference = 'Stop'
if (Test-Path variable:PSNativeCommandUseErrorActionPreference) { $PSNativeCommandUseErrorActionPreference = $false }
$repo = Split-Path -Parent $PSScriptRoot
if (-not $ConfigPath) { $ConfigPath = Join-Path $repo 'config/config.live-fanout-minimal.yaml' }
if (-not [System.IO.Path]::IsPathRooted($ConfigPath)) { throw 'ConfigPath must be absolute.' }
if (-not $GoBin) { $GoBin = (Get-Command go -ErrorAction Stop).Source }
if (-not [System.IO.Path]::IsPathRooted($GoBin)) { throw 'GoBin must be absolute.' }
if (-not (Test-Path -LiteralPath $GoBin)) { throw "Go executable not found: $GoBin" }

$runId = [guid]::NewGuid().ToString('N')
$runDir = Join-Path $env:TEMP "routecache-live-fanout-$runId"
New-Item -ItemType Directory -Path $runDir | Out-Null
$goCache = Join-Path $env:TEMP 'routecache-go127-cache'
$env:GOCACHE = $goCache
$gateway = Join-Path $runDir 'gateway.exe'
$mock = Join-Path $runDir 'mock-backend.exe'
$gatewayOut = Join-Path $runDir 'gateway.stdout.log'
$gatewayErr = Join-Path $runDir 'gateway.stderr.log'
$mockOut = Join-Path $runDir 'mock.stdout.log'
$mockErr = Join-Path $runDir 'mock.stderr.log'
$gatewayProcess = $null
$mockProcess = $null
$client = [System.Net.Http.HttpClient]::new()
$client.Timeout = [TimeSpan]::FromSeconds(30)
$results = [ordered]@{ config = [System.IO.Path]::GetFullPath($ConfigPath); checks = [ordered]@{} }

function Assert-True([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}

function Start-Stream([string]$Text, [int]$MaxTokens = 16) {
    $payload = @{ model = 'live-fanout-test'; messages = @(@{ role = 'user'; content = $Text }); max_tokens = $MaxTokens; temperature = 0; stream = $true } | ConvertTo-Json -Depth 8 -Compress
    $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Post, 'http://127.0.0.1:18080/v1/chat/completions')
    $request.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', 'sk-live-fanout-test-only')
    $request.Content = [System.Net.Http.StringContent]::new($payload, [System.Text.Encoding]::UTF8, 'application/json')
    $timer = [System.Diagnostics.Stopwatch]::StartNew()
    $response = $client.SendAsync($request, [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).GetAwaiter().GetResult()
    $responseTimer = $timer.Elapsed.TotalMilliseconds
    $stream = $response.Content.ReadAsStreamAsync().GetAwaiter().GetResult()
    $reader = [System.IO.StreamReader]::new($stream, [System.Text.Encoding]::UTF8)
    return [pscustomobject]@{ Request = $request; Response = $response; Reader = $reader; HeadersMs = $responseTimer; Started = [DateTimeOffset]::UtcNow }
}

function Read-Event($Reader) {
    $lines = [System.Collections.Generic.List[string]]::new()
    while ($true) {
        $line = $Reader.ReadLine()
        if ($null -eq $line) { return $null }
        if ($line.Length -eq 0) {
            if ($lines.Count -gt 0) { return ($lines -join "`n") }
            continue
        }
        $lines.Add($line)
    }
}

function Read-VisibleEvent($Stream) {
    $timer = [System.Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt 10) {
        $event = Read-Event $Stream.Reader
        if ($null -eq $event) { throw 'SSE ended before visible content arrived.' }
        foreach ($line in ($event -split "`n")) {
            if (-not $line.StartsWith('data: ')) { continue }
            $data = $line.Substring(6)
            if ($data -eq '[DONE]') { continue }
            $obj = $data | ConvertFrom-Json
            if ($obj.choices -and $obj.choices[0].delta.content) {
                return [pscustomobject]@{ Event = $event; ElapsedMs = $timer.Elapsed.TotalMilliseconds; Content = [string]$obj.choices[0].delta.content }
            }
        }
    }
    throw 'Timed out waiting for visible SSE content.'
}

function Complete-Stream($Stream, [int]$AlreadySeenDone = 0) {
    $done = $AlreadySeenDone
    $dataAfterDone = $false
    while ($true) {
        $event = Read-Event $Stream.Reader
        if ($null -eq $event) { break }
        foreach ($line in ($event -split "`n")) {
            if ($line -eq 'data: [DONE]') { $done++; continue }
            if ($done -gt 0 -and $line.StartsWith('data:')) { $dataAfterDone = $true }
        }
    }
    Assert-True ($done -eq 1) "Expected exactly one SSE [DONE], got $done."
    Assert-True (-not $dataAfterDone) 'Found SSE data after [DONE].'
    $status = [int]$Stream.Response.StatusCode
    $Stream.Reader.Dispose(); $Stream.Response.Dispose(); $Stream.Request.Dispose()
    Assert-True ($status -eq 200) "Expected HTTP 200, got $status."
    return $status
}

try {
    & $GoBin -C $repo build -o $gateway ./cmd/gateway
    if ($LASTEXITCODE -ne 0) { throw 'gateway build failed' }
    & $GoBin -C $repo build -o $mock ./services/mock-backend
    if ($LASTEXITCODE -ne 0) { throw 'mock-backend build failed' }

    $mockArgs = '-addr 127.0.0.1:19001 -node-id mock-live -model-name mock -base-latency-ms 180 -tpot-ms 70 -tokens-min 64 -tokens-max 64 -tpot-batch-profile none -prefix-cache-capacity 0'
    $mockProcess = Start-Process -FilePath $mock -ArgumentList $mockArgs -PassThru -WindowStyle Hidden -RedirectStandardOutput $mockOut -RedirectStandardError $mockErr
    $gatewayArgs = '-config "' + [System.IO.Path]::GetFullPath($ConfigPath) + '"'
    $gatewayProcess = Start-Process -FilePath $gateway -ArgumentList $gatewayArgs -PassThru -WindowStyle Hidden -RedirectStandardOutput $gatewayOut -RedirectStandardError $gatewayErr

    $ready = $false
    for ($i = 0; $i -lt 100; $i++) {
        if ($mockProcess.HasExited -or $gatewayProcess.HasExited) { throw 'Mock or gateway exited during startup.' }
        try {
            $probe = $client.GetAsync('http://127.0.0.1:18080/v1/models').GetAwaiter().GetResult()
            $probe.Dispose(); $ready = $true; break
        } catch { Start-Sleep -Milliseconds 100 }
    }
    Assert-True $ready 'Gateway HTTP listener did not become ready.'

    # Late waiter joins only after the leader has emitted visible content.
    $bodyA = 'live-fanout-http-late-join-' + $runId
    $leader = Start-Stream $bodyA
    Assert-True ($leader.Response.Headers.GetValues('X-Cache-Status') -contains 'MISS') 'Leader was not a cache MISS.'
    $leaderVisible = Read-VisibleEvent $leader
    Start-Sleep -Milliseconds 100
    $waiter = Start-Stream $bodyA
    $waiterStatus = [string]$waiter.Response.Headers.GetValues('X-Cache-Status')[0]
    $waiterMode = [string]$waiter.Response.Headers.GetValues('X-Singleflight-Delivery-Mode')[0]
    Assert-True ($waiterStatus -eq 'MERGED') "Late waiter status=$waiterStatus."
    Assert-True ($waiterMode -eq 'live_fanout') "Late waiter mode=$waiterMode."
    $waiterVisible = Read-VisibleEvent $waiter
    Assert-True ($waiterVisible.Content -eq $leaderVisible.Content) 'Waiter did not receive the already-generated visible prefix.'
    $leaderDone = Complete-Stream $leader
    $waiterDone = Complete-Stream $waiter
    $results.checks.late_join_prefix_sse = [ordered]@{ pass = $true; leader_status = 'MISS'; waiter_status = $waiterStatus; delivery_mode = $waiterMode; waiter_first_visible_ms = [math]::Round($waiterVisible.ElapsedMs, 2); leader_headers_ms = [math]::Round($leader.HeadersMs, 2); both_http_200_and_single_done = $true }

    # The completed response is now a stored hit, still encoded as valid SSE.
    $hit = Start-Stream $bodyA
    $hitStatus = [string]$hit.Response.Headers.GetValues('X-Cache-Status')[0]
    Assert-True ($hitStatus -eq 'HIT') "Stored response status=$hitStatus."
    $null = Complete-Stream $hit
    $results.checks.stored_hit_sse = [ordered]@{ pass = $true; cache_status = $hitStatus; delivery_mode = [string]$hit.Response.Headers.GetValues('X-Singleflight-Delivery-Mode')[0] }

    # Leader cancellation must detach only the leader subscription.
    $bodyB = 'live-fanout-http-leader-cancel-' + $runId
    $cancelLeader = Start-Stream $bodyB
    $null = Read-VisibleEvent $cancelLeader
    $survivor = Start-Stream $bodyB
    Assert-True ([string]$survivor.Response.Headers.GetValues('X-Singleflight-Delivery-Mode')[0] -eq 'live_fanout') 'Surviving waiter did not subscribe live.'
    $null = Read-VisibleEvent $survivor
    $cancelLeader.Reader.Dispose(); $cancelLeader.Response.Dispose(); $cancelLeader.Request.Dispose()
    $null = Complete-Stream $survivor
    $results.checks.leader_disconnect_waiter_survives = [ordered]@{ pass = $true; survivor_http_200_and_single_done = $true }

    # Fill the per-flight subscriber bound (leader + one live waiter). The next
    # identical waiter must fall back to complete replay; its wait is measured.
    $bodyC = 'live-fanout-http-subscriber-cap-' + $runId
    $capLeader = Start-Stream $bodyC 64
    $null = Read-VisibleEvent $capLeader
    $capWaiter = Start-Stream $bodyC 64
    $null = Read-VisibleEvent $capWaiter
    $fallbackStart = [DateTimeOffset]::UtcNow
    $fallbackJob = Start-Job -ArgumentList $bodyC -ScriptBlock {
        param($text)
        $client = [System.Net.Http.HttpClient]::new()
        $client.Timeout = [TimeSpan]::FromSeconds(30)
        $payload = @{ model = 'live-fanout-test'; messages = @(@{ role = 'user'; content = $text }); max_tokens = 64; temperature = 0; stream = $true } | ConvertTo-Json -Depth 8 -Compress
        $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Post, 'http://127.0.0.1:18080/v1/chat/completions')
        $request.Headers.Authorization = [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Bearer', 'sk-live-fanout-test-only')
        $request.Content = [System.Net.Http.StringContent]::new($payload, [System.Text.Encoding]::UTF8, 'application/json')
        $timer = [System.Diagnostics.Stopwatch]::StartNew()
        $response = $client.SendAsync($request, [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).GetAwaiter().GetResult()
        $headersMs = $timer.Elapsed.TotalMilliseconds
        $body = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        $doneCount = ([regex]::Matches($body, 'data: \[DONE\]')).Count
        $result = [pscustomobject]@{ status = [int]$response.StatusCode; cache = [string]$response.Headers.GetValues('X-Cache-Status')[0]; mode = [string]$response.Headers.GetValues('X-Singleflight-Delivery-Mode')[0]; headers_ms = $headersMs; done_count = $doneCount }
        $response.Dispose(); $request.Dispose(); $client.Dispose()
        return $result
    }
    $null = Complete-Stream $capLeader
    $null = Complete-Stream $capWaiter
    if (-not (Wait-Job -Job $fallbackJob -Timeout 20)) { Stop-Job $fallbackJob; throw 'Resource-cap complete-replay fallback did not finish.' }
    $fallback = Receive-Job -Job $fallbackJob
    Remove-Job -Job $fallbackJob
    $fallbackWaitMs = [DateTimeOffset]::UtcNow.Subtract($fallbackStart).TotalMilliseconds
    Assert-True ($fallback.status -eq 200 -and $fallback.done_count -eq 1) 'Resource-cap fallback did not complete with one SSE terminal.'
    Assert-True ($fallback.cache -eq 'MERGED' -and $fallback.mode -eq 'fanout_bypassed') "Fallback classification/mode=$($fallback.cache)/$($fallback.mode)."
    $results.checks.subscriber_cap_complete_replay = [ordered]@{ pass = $true; cache_status = $fallback.cache; delivery_mode = $fallback.mode; fallback_wait_ms = [math]::Round($fallbackWaitMs, 2); http_200_and_single_done = $true }

    # A distinct active flight beyond the global flight bound is sent through
    # the same explicit bypass path; record its duration/result rather than drop it.
    $capLeader = Start-Stream ('live-fanout-http-flight-cap-leader-' + $runId)
    $null = Read-VisibleEvent $capLeader
    $bypass = Start-Stream ('live-fanout-http-flight-cap-bypass-' + $runId)
    $bypassMode = [string]$bypass.Response.Headers.GetValues('X-Singleflight-Delivery-Mode')[0]
    Assert-True ($bypassMode -eq 'fanout_bypassed') "Active-flight-cap mode=$bypassMode."
    $null = Complete-Stream $bypass
    $null = Complete-Stream $capLeader
    $results.checks.active_flight_cap_bypass = [ordered]@{ pass = $true; delivery_mode = $bypassMode; fallback_completed = $true }

    # In the shadow candidate, completed MISS requests must feed the residual
    # window. Inspect structured decision evidence from the actual gateway
    # process; do not infer calibration from a startup banner alone.
    $shadowScores = @()
    foreach ($line in (Get-Content -LiteralPath $gatewayOut)) {
        try { $entry = $line | ConvertFrom-Json } catch { continue }
        foreach ($evidence in @($entry.route_decision_evidence)) {
            foreach ($score in @($evidence.candidate_scores)) {
                if ($score.prediction_guard_mode -eq 'shadow') { $shadowScores += $score }
            }
        }
    }
    if ($ConfigPath -match 'prediction-guard-shadow-candidate') {
        $trained = @($shadowScores | Where-Object { $_.ttft_residual_samples -gt 0 })
        Assert-True ($shadowScores.Count -gt 0) 'Shadow candidate emitted no per-candidate decision evidence.'
        Assert-True ($trained.Count -gt 0) 'Completed backend MISS requests did not grow the TTFT residual window.'
        $gatewayLogText = (Get-Content -LiteralPath $gatewayOut -Raw) + (Get-Content -LiteralPath $gatewayErr -Raw)
        Assert-True (-not $gatewayLogText.Contains('live-fanout-http-')) 'Synthetic prompt text unexpectedly appeared in gateway logs.'
        Assert-True (-not $gatewayLogText.Contains('sk-live-fanout-test-only')) 'Test API key unexpectedly appeared in gateway logs.'
        $maxDecisionLineBytes = 0
        foreach ($line in (Get-Content -LiteralPath $gatewayOut)) {
            try { $entry = $line | ConvertFrom-Json } catch { continue }
            if ($entry.msg -eq 'request' -and $entry.route_decision_evidence) {
                $maxDecisionLineBytes = [math]::Max($maxDecisionLineBytes, [System.Text.Encoding]::UTF8.GetByteCount($line))
            }
        }
        $last = $trained[-1]
        $results.checks.prediction_guard_shadow = [ordered]@{
            pass = $true; mode = 'shadow'; decisions = $shadowScores.Count
            max_residual_samples = [int](($trained | Measure-Object -Property ttft_residual_samples -Maximum).Maximum)
            residual_source = [string]$last.ttft_residual_source
            conservative_estimate_ms = [double]$last.conservative_ttft_ms
            routing_selection_unchanged_by_guard = ([string]$last.prediction_guard_reason -like 'shadow_*')
            max_route_evidence_line_bytes = $maxDecisionLineBytes
            gateway_stdout_bytes = (Get-Item -LiteralPath $gatewayOut).Length
            prompt_and_test_key_absent = $true
        }
    }

    $results.status = 'PASS'
    $results.go_version = (& $GoBin version)
    $results.gateway_sha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $gateway).Hash.ToLowerInvariant()
    $results.mock_sha256 = (Get-FileHash -Algorithm SHA256 -LiteralPath $mock).Hash.ToLowerInvariant()
    $outPath = Join-Path $repo 'experiments/live-fanout-http-check-20260930.json'
    $results | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $outPath -Encoding utf8
    Write-Host "live_fanout HTTP correctness checks passed: $outPath" -ForegroundColor Green
}
catch {
    $results.status = 'FAIL'
    $results.error = $_.Exception.Message
    $outPath = Join-Path $repo 'experiments/live-fanout-http-check-20260930.json'
    $results | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $outPath -Encoding utf8
    if (Test-Path -LiteralPath $gatewayErr) { Get-Content -LiteralPath $gatewayErr -Tail 80 }
    if (Test-Path -LiteralPath $mockErr) { Get-Content -LiteralPath $mockErr -Tail 40 }
    throw
}
finally {
    $client.Dispose()
    foreach ($proc in @($gatewayProcess, $mockProcess)) {
        if ($null -ne $proc -and -not $proc.HasExited) { Stop-Process -Id $proc.Id -Force; $proc.WaitForExit() }
    }
}
