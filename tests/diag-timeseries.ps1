# 时序诊断：把一次压测拆成每秒一格，看倾斜到底发生在什么时候。
#
# 为什么必须做时序而不是只看总量：
#
#   总量对比会把"前 7 秒严重倾斜、后 20 秒反向补偿"平均成一个
#   看起来正常的 50/50。此前多轮对照测得的分布（16/84、82/18、86/14）
#   互相矛盾，正是因为只看了总量——它们很可能是同一种**暂态**
#   在不同截止时刻的快照。
#
# 同时采样网关侧的实例信号（熔断状态、EWMA 错误率、在途数），
# 用于判断倾斜是被什么推动的。
#
# 用法：
#   pwsh -File tests/diag-timeseries.ps1 -Rate 23 -Duration 30s

[CmdletBinding()]
param(
    [double]$Rate = 23,
    [string]$Duration = '30s',
    [string]$Warmup = '3s',
    [int]$DatasetSize = 100,
    [int]$MaxTokens = 48,
    [int]$SystemPromptRepeats = 30,
    [int]$Concurrency = 16,
    [switch]$SkipReset
)

$ErrorActionPreference = 'Stop'
# --- 跨设备路径规则（对应 docs/governance/path-and-naming-standard.md）---
# 根目录只从绝对路径来源获得：MAAS_GATEWAY_PROJECT_ROOT（绝对路径），或脚本自身位置。
# 仓库内子路径基于项目根解析；不得写入本机盘符或用户名，换机器/换盘符后行为一致。
if ($env:MAAS_GATEWAY_PROJECT_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_PROJECT_ROOT)) { throw "MAAS_GATEWAY_PROJECT_ROOT 必须是绝对路径: $env:MAAS_GATEWAY_PROJECT_ROOT" }
$RepoRoot = if ($env:MAAS_GATEWAY_PROJECT_ROOT) {
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_PROJECT_ROOT)
} else {
    Split-Path -Parent $PSScriptRoot
}
if (-not [System.IO.Path]::IsPathRooted($RepoRoot)) { throw "仓库根目录必须是绝对路径: $RepoRoot" }
$BinDir = Join-Path $RepoRoot 'bin'
$ConfigDir = Join-Path $RepoRoot 'config'
if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_ARTIFACTS_ROOT)) { throw "MAAS_GATEWAY_ARTIFACTS_ROOT 必须是绝对路径: $env:MAAS_GATEWAY_ARTIFACTS_ROOT" }
$ArtifactsDir = if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT) {
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_ARTIFACTS_ROOT)
} else {
    Join-Path $RepoRoot 'artifacts'
}
Set-Location $RepoRoot

$GatewayURL = 'http://127.0.0.1:8080'
$Key = 'sk-dev-local-only'
$Tenant = 'benchmark'
$MockPorts = @(9001, 9002)

# 动态解析模型名，不写死。
#
# 这里踩过一个坑：脚本里写死 ?explain=m1，而实际模型名是
# qwen2.5-14b-instruct，接口返回 {"error":"没有可用的后端实例"}，
# 采样结果为空白却被当成"门控没触发"，得出了完全错误的结论。
# 模型名从 /debug/instances 里读，永远与实际配置一致。
function Get-ModelName {
    $d = Invoke-RestMethod -Uri "$GatewayURL/debug/instances" -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10
    return $d.instances[0].model
}

function Get-Completed {
    param([int]$Port)
    $raw = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/metrics" -f $Port) -TimeoutSec 5 -UseBasicParsing
    $m = [regex]::Match($raw.Content, 'mock:requests_completed_total\{[^}]*\}\s+(\d+)')
    if (-not $m.Success) { return -1 }
    return [int64]$m.Groups[1].Value
}

# 解析 '30s' / '500ms' / '2m' 这类时长字面量。
#
# 不能用 [TimeSpan]::Parse：它只认 '00:00:30' 形式，
# 传入 '30s' 会直接抛 "was not recognized as a valid TimeSpan"。
function ConvertTo-Seconds {
    param([string]$Spec)
    $m = [regex]::Match($Spec, '^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h)?\s*$')
    if (-not $m.Success) { throw "无法解析时长: $Spec" }
    $v = [double]$m.Groups[1].Value
    switch ($m.Groups[2].Value) {
        'ms' { return $v / 1000.0 }
        'm'  { return $v * 60.0 }
        'h'  { return $v * 3600.0 }
        default { return $v }
    }
}

$model = Get-ModelName
Write-Host "`n########## 时序诊断 ##########" -ForegroundColor Cyan
Write-Host "模型=$model  速率=$Rate req/s  时长=$Duration  预热=$Warmup`n"

if (-not $SkipReset) {
    foreach ($port in $MockPorts) {
        try { Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/up" -f $port) -Method POST -TimeoutSec 5 | Out-Null } catch { }
        try { Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/reset" -f $port) -Method POST -TimeoutSec 5 | Out-Null } catch { }
    }
    Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    Start-Sleep -Seconds 1
}

$before = @{}
foreach ($port in $MockPorts) { $before[$port] = Get-Completed -Port $port }

$csv = "$ArtifactsDir/diag_timeseries.csv"
$gen = Start-Process -FilePath "$BinDir/loadgen.exe" -ArgumentList @(
    '-url', $GatewayURL, '-key', $Key, '-label', 'ts',
    '-concurrency', "$Concurrency", '-duration', $Duration, '-warmup', $Warmup,
    '-repeat-ratio', '0.5', '-dataset-size', "$DatasetSize",
    '-max-tokens', "$MaxTokens", '-system-prompt-repeats', "$SystemPromptRepeats",
    '-tenant', $Tenant, '-rps', "$Rate", '-csv', ('"{0}"' -f $csv), '-quiet'
) -PassThru -WindowStyle Hidden

$totalSec = (ConvertTo-Seconds $Duration) + (ConvertTo-Seconds $Warmup)
$prevA = $before[9001]; $prevB = $before[9002]

Write-Host ("{0,4} {1,8} {2,8} {3,8} | {4}" -f 't', 'dA', 'dB', 'cumA%', 'mock-a[bkr ewmaErr inflight ewmaTTFT]  mock-b[...]') -ForegroundColor DarkGray
Write-Host ('-' * 118) -ForegroundColor DarkGray

$cumA = 0; $cumB = 0
$t = 0
while (-not $gen.HasExited -and $t -lt ($totalSec + 10)) {
    Start-Sleep -Seconds 1
    $t++
    $a = Get-Completed -Port 9001
    $b = Get-Completed -Port 9002
    $dA = $a - $prevA; $dB = $b - $prevB
    $prevA = $a; $prevB = $b
    $cumA += $dA; $cumB += $dB
    $cumPct = if (($cumA + $cumB) -gt 0) { $cumA / ($cumA + $cumB) } else { 0 }

    $sigA = '?'; $sigB = '?'
    try {
        $inst = Invoke-RestMethod -Uri "$GatewayURL/debug/instances" -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 5
        $ia = $inst.instances | Where-Object { $_.id -eq 'mock-a' }
        $ib = $inst.instances | Where-Object { $_.id -eq 'mock-b' }
        $sigA = "{0,-6} {1,7:N3} {2,4} {3,7:N0}" -f $ia.breaker, $ia.signals.ewma_error_rate, $ia.signals.inflight, $ia.signals.ewma_ttft_ms
        $sigB = "{0,-6} {1,7:N3} {2,4} {3,7:N0}" -f $ib.breaker, $ib.signals.ewma_error_rate, $ib.signals.inflight, $ib.signals.ewma_ttft_ms
    } catch { }

    $color = if ([math]::Abs($cumPct - 0.5) -gt 0.15) { 'Yellow' } else { 'Gray' }
    Write-Host ("{0,4} {1,8} {2,8} {3,7:P1}  | [{4}]  [{5}]" -f $t, $dA, $dB, $cumPct, $sigA, $sigB) -ForegroundColor $color
}

if (-not $gen.HasExited) { $gen.WaitForExit(15000) | Out-Null }

$json = $csv -replace '\.csv$', '_summary.json'
Start-Sleep -Milliseconds 500

Write-Host "`n--- 最终 ---" -ForegroundColor Cyan
Write-Host ("  累计后端请求: mock-a={0}  mock-b={1}  占比={2:P1}" -f $cumA, $cumB, $cumPct)
if (Test-Path $json) {
    $sum = Get-Content $json -Raw | ConvertFrom-Json
    Write-Host ("  P99 TTFT={0:N1}ms  P50={1:N1}ms  吞吐={2:N2} req/s  失败={3}  命中={4} 未命中={5}" -f `
        $sum.ttft_ms.p99, $sum.ttft_ms.p50, $sum.qps, $sum.failed, $sum.cache.hit, $sum.cache.miss)
}

# 收尾状态：这是判断"是否把污染留给了下一轮"的关键。
Write-Host "`n--- 收尾时的实例信号（决定下一轮是否被污染）---" -ForegroundColor Yellow
$inst = Invoke-RestMethod -Uri "$GatewayURL/debug/instances" -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 5
$inst.instances | ForEach-Object {
    Write-Host ("  {0}: breaker={1} ewma_err={2:N3} ewma_ttft={3:N0}ms inflight={4} total={5} failures={6}" -f `
        $_.id, $_.breaker, $_.signals.ewma_error_rate, $_.signals.ewma_ttft_ms, $_.signals.inflight, $_.total_requests, $_.total_failures)
}
