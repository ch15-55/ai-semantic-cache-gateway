# Final scoring run: direct backend Baseline versus the optimised gateway.
# It deliberately does not use tools/baseline: the scoring Baseline is a direct
# OpenAI-compatible backend endpoint, matching the competition wording.

[CmdletBinding()]
param(
    [Parameter(Mandatory)] [string]$DirectUrl,
    [Parameter(Mandatory)] [string]$GatewayUrl,
    [Parameter(Mandatory)] [string]$Model,
    [Parameter(Mandatory)] [double]$Rate,
    [string]$GatewayKey = $env:MAAS_GATEWAY_FINAL_API_KEY,
    [string]$GatewayAdminKey = $env:MAAS_GATEWAY_FINAL_ADMIN_KEY,
    [string]$DirectKey = '',
    [string]$Config = 'config/final.example.yaml',
    [string]$BackendArgumentsFile = '',
    [string]$BackendResetScript = '',
    [switch]$AllowWarmBackend,
    [int]$Rounds = 2,
    [string]$Duration = '10m',
    [string]$Warmup = '30s',
    [int]$Concurrency = 256,
    [int]$DatasetSize = 200,
    [int]$MaxTokens = 128,
    [int]$PrefixPool = 4,
    [int]$SystemPromptRepeats = 40,
    [int]$TraceSeed = 20260923,
    [string]$OutputDir = ''
)

$ErrorActionPreference = 'Stop'
if ($Rate -le 0) { throw 'Rate must be greater than zero for the required open-loop experiment.' }
if ($Rounds -lt 1) { throw 'Rounds must be at least one.' }
if ($PrefixPool -lt 2) { throw 'PrefixPool must be at least two to attribute prefix affinity.' }
if ($env:MAAS_GATEWAY_PROJECT_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_PROJECT_ROOT)) {
    throw 'MAAS_GATEWAY_PROJECT_ROOT must be an absolute path.'
}
$RepoRoot = if ($env:MAAS_GATEWAY_PROJECT_ROOT) { [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_PROJECT_ROOT) } else { Split-Path -Parent $PSScriptRoot }
if (-not [System.IO.Path]::IsPathRooted($RepoRoot)) { throw 'Repository root must be an absolute path.' }
if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_ARTIFACTS_ROOT)) {
    throw 'MAAS_GATEWAY_ARTIFACTS_ROOT must be an absolute path.'
}
$ArtifactsRoot = if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT) { [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_ARTIFACTS_ROOT) } else { Join-Path $RepoRoot 'artifacts' }
if (-not $OutputDir) { $OutputDir = Join-Path $ArtifactsRoot ('final-' + (Get-Date).ToString('yyyyMMdd-HHmmss')) }
if (-not [System.IO.Path]::IsPathRooted($OutputDir)) { $OutputDir = Join-Path $ArtifactsRoot $OutputDir }
$OutputDir = [System.IO.Path]::GetFullPath($OutputDir)
New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null

function Resolve-InputPath([string]$Value, [string]$Description, [bool]$Required) {
    if ([string]::IsNullOrWhiteSpace($Value)) {
        if ($Required) { throw "$Description is required." }
        return ''
    }
    $path = if ([System.IO.Path]::IsPathRooted($Value)) { $Value } else { Join-Path $RepoRoot $Value }
    $path = [System.IO.Path]::GetFullPath($path)
    if (-not (Test-Path $path)) { throw "$Description not found: $path" }
    return $path
}

function Join-Url([string]$Base, [string]$Path) { return ($Base.TrimEnd('/') + '/' + $Path.TrimStart('/')) }
function Get-Headers([string]$Key) { if ([string]::IsNullOrWhiteSpace($Key)) { return @{} }; return @{ Authorization = "Bearer $Key" } }
function Get-Median([double[]]$Values) {
    if ($Values.Count -eq 0) { return 0 }
    $ordered = @($Values | Sort-Object)
    $middle = [int]($ordered.Count / 2)
    if ($ordered.Count % 2) { return $ordered[$middle] }
    return ($ordered[$middle - 1] + $ordered[$middle]) / 2
}
function Reduction([double]$Base, [double]$Optimised) { if ($Base -le 0) { return 0 }; return (($Base - $Optimised) / $Base) * 100 }

$ConfigPath = Resolve-InputPath $Config 'Configuration' $true
$BackendArgumentsPath = Resolve-InputPath $BackendArgumentsFile 'Backend arguments record' $true
$ResetPath = Resolve-InputPath $BackendResetScript 'Backend reset script' (-not $AllowWarmBackend)
$LoadGen = Join-Path $RepoRoot 'bin/loadgen.exe'
if (-not (Test-Path $LoadGen)) { throw "loadgen executable not found: $LoadGen. Build it before running this script." }

$GatewayHeaders = Get-Headers $GatewayKey
$AdminHeaders = Get-Headers $(if ($GatewayAdminKey) { $GatewayAdminKey } else { $GatewayKey })
$DirectHeaders = Get-Headers $DirectKey

function Assert-Endpoint([string]$Name, [string]$Uri, [hashtable]$Headers) {
    try { Invoke-WebRequest -Uri $Uri -Headers $Headers -TimeoutSec 15 | Out-Null } catch { throw "$Name is unavailable: $($_.Exception.Message)" }
}
function Reset-Gateway {
    try {
        Invoke-RestMethod -Uri (Join-Url $GatewayUrl '/debug/cache?action=reset') -Method Post -Headers $AdminHeaders -TimeoutSec 20 | Out-Null
        Invoke-RestMethod -Uri (Join-Url $GatewayUrl '/debug/instances?action=reset') -Method Post -Headers $AdminHeaders -TimeoutSec 20 | Out-Null
    } catch { throw "Gateway state reset failed: $($_.Exception.Message)" }
}
function Reset-Backend([string]$Face, [int]$Round) {
    if ($ResetPath) {
        & $ResetPath -Face $Face -Round $Round
        if ($LASTEXITCODE -ne 0) { throw "Backend reset script failed for $Face round $Round." }
        return $true
    }
    return $false
}
function Invoke-Face([string]$Face, [string]$Url, [string]$Key, [string]$Trace, [int]$Round) {
    $tag = 'final_{0}_r{1}' -f $Face, $Round
    $csv = Join-Path $OutputDir ($tag + '.csv')
    $log = Join-Path $OutputDir ($tag + '.log')
    $args = @('-trace', $Trace, '-url', $Url, '-key', $Key, '-model', $Model,
        '-concurrency', "$Concurrency", '-rps', "$Rate", '-label', $tag, '-csv', $csv)
    & $LoadGen @args *>&1 | Tee-Object -FilePath $log | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "loadgen failed for $tag; see $log" }
    $summary = $csv -replace '\.csv$', '_summary.json'
    if (-not (Test-Path $summary)) { throw "Summary not created for ${tag}: $summary" }
    return [pscustomobject]@{ tag = $tag; csv = $csv; log = $log; summary_path = $summary; summary = (Get-Content $summary -Raw | ConvertFrom-Json) }
}

Write-Host "`n========== Final 10-minute A/C benchmark ==========" -ForegroundColor Cyan
Write-Host "Direct Baseline: $DirectUrl"
Write-Host "Optimised gateway: $GatewayUrl"
Write-Host "Model=$Model rate=$Rate req/s duration=$Duration rounds=$Rounds prefix-pool=$PrefixPool"
if ($AllowWarmBackend) { Write-Warning 'Warm-backend mode is enabled. The JSON result will be marked not score-ready.' }

Assert-Endpoint 'gateway /readyz' (Join-Url $GatewayUrl '/readyz') @{}
try { Assert-Endpoint 'direct backend /health' (Join-Url $DirectUrl '/health') $DirectHeaders } catch { Assert-Endpoint 'direct backend /v1/models' (Join-Url $DirectUrl '/v1/models') $DirectHeaders }

Copy-Item -LiteralPath $ConfigPath -Destination (Join-Path $OutputDir 'config.snapshot.yaml') -Force
Copy-Item -LiteralPath $BackendArgumentsPath -Destination (Join-Path $OutputDir 'backend-arguments.snapshot.txt') -Force
$trace = Join-Path $OutputDir 'final-trace.jsonl'
& $LoadGen -trace-out $trace -rps $Rate -duration $Duration -warmup $Warmup -repeat-ratio 0.5 `
    -dataset-size $DatasetSize -max-tokens $MaxTokens -system-prompt-repeats $SystemPromptRepeats `
    -prefix-pool $PrefixPool -trace-seed $TraceSeed | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Fixed-trace generation failed.' }

$runs = @()
for ($round = 1; $round -le $Rounds; $round++) {
    $order = if ($round % 2 -eq 1) { @('direct', 'gateway') } else { @('gateway', 'direct') }
    Write-Host ("`nRound {0}/{1}: {2}" -f $round, $Rounds, ($order -join ' -> ')) -ForegroundColor Yellow
    foreach ($face in $order) {
        $coldReset = Reset-Backend $face $round
        Reset-Gateway
        Start-Sleep -Seconds 2
        $url = if ($face -eq 'direct') { $DirectUrl } else { $GatewayUrl }
        $key = if ($face -eq 'direct') { $DirectKey } else { $GatewayKey }
        $run = Invoke-Face $face $url $key $trace $round
        $s = $run.summary
        $invalid = @()
        if ([int]$s.failed -ne 0) { $invalid += "failed=$($s.failed)" }
        if ([int]$s.in_flight -ne 0) { $invalid += "in_flight=$($s.in_flight)" }
        if (-not [bool]$s.rate_ok) { $invalid += 'offered rate not achieved' }
        if ([double]$s.trace.dispatch_lag_p99 -gt 1000) { $invalid += "dispatch_lag_p99=$($s.trace.dispatch_lag_p99)ms" }
        $entry = [pscustomobject]@{
            round = $round; face = $face; order = ($order -join '>'); cold_backend_reset = $coldReset
            valid = ($invalid.Count -eq 0 -and -not $AllowWarmBackend); invalid_reasons = $invalid
            csv = $run.csv; summary = $run.summary_path
            total = [int]$s.total; failed = [int]$s.failed; in_flight = [int]$s.in_flight; rate_ok = [bool]$s.rate_ok
            dispatch_lag_p99_ms = [double]$s.trace.dispatch_lag_p99
            ttft_p50_ms = [double]$s.ttft_ms.p50; ttft_p99_ms = [double]$s.ttft_ms.p99
            tpot_mean_ms = [double]$s.tpot_ms.mean; tpot_p99_ms = [double]$s.tpot_ms.p99
            qps = [double]$s.qps; tokens_per_sec = [double]$s.tokens_per_sec
            hit = [int]$s.cache.hit; merged = [int]$s.cache.merged; miss = [int]$s.cache.miss; bypass = [int]$s.cache.bypass
        }
        $runs += $entry
        $state = if ($entry.valid) { 'VALID' } else { 'INVALID' }
        Write-Host ("  {0,-7} n={1} TTFT P99={2:N1}ms TPOT P99={3:N2}ms failures={4} [{5}]" -f $face, $entry.total, $entry.ttft_p99_ms, $entry.tpot_p99_ms, $entry.failed, $state) -ForegroundColor $(if ($entry.valid) { 'Green' } else { 'Red' })
        foreach ($reason in $invalid) { Write-Host "    x $reason" -ForegroundColor Red }
    }
}

$directRuns = @($runs | Where-Object { $_.face -eq 'direct' -and $_.valid })
$gatewayRuns = @($runs | Where-Object { $_.face -eq 'gateway' -and $_.valid })
$scoreReady = $directRuns.Count -eq $Rounds -and $gatewayRuns.Count -eq $Rounds
$summary = [pscustomobject]@{
    score_ready = $scoreReady
    valid_direct_rounds = $directRuns.Count
    valid_gateway_rounds = $gatewayRuns.Count
    direct_ttft_p99_median_ms = Get-Median @($directRuns | ForEach-Object { [double]$_.ttft_p99_ms })
    gateway_ttft_p99_median_ms = Get-Median @($gatewayRuns | ForEach-Object { [double]$_.ttft_p99_ms })
    direct_tpot_p99_median_ms = Get-Median @($directRuns | ForEach-Object { [double]$_.tpot_p99_ms })
    gateway_tpot_p99_median_ms = Get-Median @($gatewayRuns | ForEach-Object { [double]$_.tpot_p99_ms })
    direct_tpot_mean_median_ms = Get-Median @($directRuns | ForEach-Object { [double]$_.tpot_mean_ms })
    gateway_tpot_mean_median_ms = Get-Median @($gatewayRuns | ForEach-Object { [double]$_.tpot_mean_ms })
}
$summary | Add-Member -NotePropertyName ttft_p99_reduction_pct -NotePropertyValue (Reduction $summary.direct_ttft_p99_median_ms $summary.gateway_ttft_p99_median_ms)
$summary | Add-Member -NotePropertyName tpot_p99_reduction_pct -NotePropertyValue (Reduction $summary.direct_tpot_p99_median_ms $summary.gateway_tpot_p99_median_ms)
$summary | Add-Member -NotePropertyName tpot_mean_reduction_pct -NotePropertyValue (Reduction $summary.direct_tpot_mean_median_ms $summary.gateway_tpot_mean_median_ms)

$result = [pscustomobject]@{
    generated_at = (Get-Date).ToString('o')
    protocol = [pscustomobject]@{
        direct_baseline = $true; fixed_trace = $true; alternating_order = $true; duration = $Duration
        repeat_ratio = 0.5; rate = $Rate; rounds = $Rounds; prefix_pool = $PrefixPool
        backend_reset_script = [bool]$ResetPath; allow_warm_backend = [bool]$AllowWarmBackend
    }
    inputs = [pscustomobject]@{
        model = $Model; direct_url = $DirectUrl; gateway_url = $GatewayUrl
        config_sha256 = (Get-FileHash $ConfigPath -Algorithm SHA256).Hash
        backend_arguments_sha256 = (Get-FileHash $BackendArgumentsPath -Algorithm SHA256).Hash
        trace_sha256 = (Get-FileHash $trace -Algorithm SHA256).Hash
    }
    per_run = $runs
    summary = $summary
}
$resultPath = Join-Path $OutputDir 'final-benchmark-result.json'
$result | ConvertTo-Json -Depth 8 | Set-Content -Path $resultPath -Encoding UTF8
Write-Host "`nScore-ready: $scoreReady" -ForegroundColor $(if ($scoreReady) { 'Green' } else { 'Red' })
Write-Host ("P99 TTFT reduction: {0:N1}% | TPOT P99 reduction: {1:N1}% | TPOT mean reduction: {2:N1}%" -f $summary.ttft_p99_reduction_pct, $summary.tpot_p99_reduction_pct, $summary.tpot_mean_reduction_pct)
Write-Host "Artifacts: $OutputDir" -ForegroundColor Cyan
Write-Host "Result:    $resultPath" -ForegroundColor Cyan
