# 异构集群实验：隔离"动态路由"本身的价值。
#
# 为什么必须单独做这个实验：
#
#   在**同构**集群（两个实例参数完全相同）里，轮询本身就是最优的负载均衡。
#   此时任何动态调度都不可能更好，只可能因为抖动而更差。
#   实测印证了这一点（50 req/s，缓存关闭）：
#
#     Baseline（轮询）              P99 = 883.5 ms
#     网关（动态路由，缓存关闭）    P99 = 957.6 ms   ← 反而更差
#
#   因此"动态路由"的价值在**同构集群里测不出来**，必须构造异构场景：
#   一个实例明显更慢时，轮询会固执地把一半流量送给慢节点，
#   而负载感知调度应当把流量偏向快节点。
#
# 本实验的设计（每一处都为了隔离变量）：
#
#   1. 两个实例参数**刻意不同**：mock-a 快、mock-b 慢。
#      （与 p5-benchmark.ps1 的"先对齐参数"正好相反——那里是为了隔离缓存，
#        这里是为了隔离路由。）
#   2. 缓存**关闭**、前缀亲和**关闭**（config/config.routingonly.yaml）：
#      确保差异只来自负载感知路由，而不是缓存或亲和。
#   3. 开环固定速率，两面速率必须相等才有效（脚本会校验 rate_ok）。
#   4. 同时统计后端分布：如果网关真的更聪明，它给慢节点的流量应显著少于 50%。
#
# 用法：
#   pwsh -File tests/p5-hetero.ps1 -Rate 30 -Rounds 3

[CmdletBinding()]
param(
    [double]$Rate = 30,
    [string]$Duration = '30s',
    [string]$Warmup = '5s',
    [int]$Rounds = 3,
    [int]$Concurrency = 128,
    [int]$FastBaseMs = 120,
    [int]$SlowBaseMs = 300,
    [int]$DatasetSize = 100,
    [int]$MaxTokens = 48,
    [int]$SystemPromptRepeats = 30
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
$BaselineURL = 'http://127.0.0.1:8090'
$Key = 'sk-dev-local-only'
$Tenant = 'benchmark'
$LoadGen = "$BinDir/loadgen.exe"
$GatewayConfig = "$ConfigDir/config.routingonly.yaml"

Write-Host "`n########## 异构集群：动态路由 vs 轮询 ##########" -ForegroundColor Cyan
Write-Host "速率=$Rate req/s  单轮=$Duration  轮数=$Rounds  并发=$Concurrency"
Write-Host "mock-a（快）base=${FastBaseMs}ms   mock-b（慢）base=${SlowBaseMs}ms"
Write-Host "两面均关闭缓存与亲和，差异只来自负载感知路由。`n"

function Get-Completed {
    param([int]$Port)
    $raw = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/metrics" -f $Port) -TimeoutSec 10 -UseBasicParsing
    $m = [regex]::Match($raw.Content, 'mock:requests_completed_total\{[^}]*\}\s+(\d+)')
    if (-not $m.Success) { throw "无法从 :$Port 读到 completed 计数" }
    return [int64]$m.Groups[1].Value
}

# 把两个实例调成**不同**参数：这就是本实验的自变量。
function Set-Heterogeneous {
    Invoke-RestMethod -Uri ("http://127.0.0.1:9001/admin/config?baseLatencyMs={0}" -f $FastBaseMs) -Method POST -TimeoutSec 10 | Out-Null
    Invoke-RestMethod -Uri ("http://127.0.0.1:9002/admin/config?baseLatencyMs={0}" -f $SlowBaseMs) -Method POST -TimeoutSec 10 | Out-Null
    Write-Host ("  已设置：mock-a base={0}ms（快）  mock-b base={1}ms（慢）" -f $FastBaseMs, $SlowBaseMs) -ForegroundColor DarkGray
}

function Restart-GatewayRoutingOnly {
    $gw = Get-Process -Name gateway -ErrorAction SilentlyContinue
    if ($gw) { Stop-Process -Id $gw.Id -Force; Start-Sleep -Milliseconds 900 }
    Start-Process -FilePath (Join-Path $BinDir 'gateway.exe') `
        -ArgumentList '-config', ('"{0}"' -f $GatewayConfig) `
        -WorkingDirectory $RepoRoot -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $ArtifactsDir 'gw_hetero_out.log') `
        -RedirectStandardError (Join-Path $ArtifactsDir 'gw_hetero_dbg.log')
    for ($i = 0; $i -lt 20; $i++) {
        Start-Sleep -Milliseconds 500
        try {
            if ((Invoke-RestMethod -Uri "$GatewayURL/healthz" -TimeoutSec 3).status -eq 'ok') { return $true }
        } catch { }
    }
    return $false
}

function Reset-All {
    foreach ($port in 9001, 9002) {
        try { Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/up" -f $port) -Method POST -TimeoutSec 10 | Out-Null } catch { }
        try { Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/reset" -f $port) -Method POST -TimeoutSec 10 | Out-Null } catch { }
    }
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    } catch { }
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    } catch { }
    Start-Sleep -Milliseconds 600
}

if (-not (Test-Path $GatewayConfig)) {
    Write-Host "缺少 $GatewayConfig，无法隔离路由变量。" -ForegroundColor Red
    exit 1
}
Set-Heterogeneous
# 让 EWMA 与健康探测收敛到新的（异构）参数。
Start-Sleep -Seconds 6
if (-not (Restart-GatewayRoutingOnly)) {
    Write-Host "网关启动失败" -ForegroundColor Red
    exit 1
}
Write-Host "  网关已按 routingonly 配置重启（缓存关、亲和关）`n" -ForegroundColor DarkGray

$rows = @()
for ($round = 1; $round -le $Rounds; $round++) {
    Write-Host "===== 第 $round / $Rounds 轮 =====" -ForegroundColor Yellow

    # 交替顺序，抵消时间漂移。
    if ($round % 2 -eq 1) {
        $order = @(@('baseline', $BaselineURL), @('gateway', $GatewayURL))
    } else {
        $order = @(@('gateway', $GatewayURL), @('baseline', $BaselineURL))
    }

    foreach ($item in $order) {
        $name = $item[0]; $url = $item[1]
        Reset-All
        Start-Sleep -Seconds 1

        $beforeA = Get-Completed -Port 9001
        $beforeB = Get-Completed -Port 9002

        $csv = "$ArtifactsDir/hetero_${name}_r$round.csv"
        & $LoadGen -url $url -key $Key -label "hetero_${name}_r$round" `
            -concurrency $Concurrency -duration $Duration -warmup $Warmup `
            -repeat-ratio 0.5 -dataset-size $DatasetSize -max-tokens $MaxTokens `
            -system-prompt-repeats $SystemPromptRepeats -tenant $Tenant `
            -rps $Rate -csv $csv -quiet 2>&1 | Out-Null

        $j = Get-Content ($csv -replace '\.csv$', '_summary.json') -Raw | ConvertFrom-Json
        $dA = (Get-Completed -Port 9001) - $beforeA
        $dB = (Get-Completed -Port 9002) - $beforeB
        $tot = $dA + $dB
        $slowShare = if ($tot -gt 0) { $dB / $tot } else { 0 }

        $row = [pscustomobject]@{
            round      = $round
            face       = $name
            p50        = [math]::Round([double]$j.ttft_ms.p50, 1)
            p99        = [math]::Round([double]$j.ttft_ms.p99, 1)
            mean       = [math]::Round([double]$j.ttft_ms.mean, 1)
            qps        = [math]::Round([double]$j.qps, 2)
            rate_ok    = $j.rate_ok
            fast       = [int]$dA
            slow       = [int]$dB
            slow_share = [math]::Round($slowShare, 4)
            failed     = [int]$j.failed
        }
        $rows += $row
        Write-Host ("  {0,-8} P50={1,7:N1}  P99={2,7:N1}  慢节点占比={3,5:P1}  {4,6:N2} req/s  rate_ok={5}  失败={6}" -f `
            $name, $row.p50, $row.p99, $row.slow_share, $row.qps, $row.rate_ok, $row.failed) `
            -ForegroundColor $(if ($name -eq 'gateway') { 'Green' } else { 'Gray' })
    }
}

Write-Host "`n########## 汇总 ##########" -ForegroundColor Cyan
$rows | Format-Table round, face, p50, p99, mean, slow_share, qps, rate_ok, failed -AutoSize

$base = $rows | Where-Object { $_.face -eq 'baseline' }
$gate = $rows | Where-Object { $_.face -eq 'gateway' }
$bP99 = ($base | Measure-Object -Property p99 -Average).Average
$gP99 = ($gate | Measure-Object -Property p99 -Average).Average
$bSlow = ($base | Measure-Object -Property slow_share -Average).Average
$gSlow = ($gate | Measure-Object -Property slow_share -Average).Average

Write-Host ("  轮询 P99       = {0,7:N1} ms   慢节点占比 = {1,5:P1}" -f $bP99, $bSlow)
Write-Host ("  网关 P99       = {0,7:N1} ms   慢节点占比 = {1,5:P1}" -f $gP99, $gSlow)
$improve = if ($bP99 -gt 0) { ($bP99 - $gP99) / $bP99 * 100 } else { 0 }
Write-Host ("  P99 降低率     = {0,7:N1}%" -f $improve) -ForegroundColor $(if ($improve -ge 30) { 'Green' } else { 'Yellow' })
Write-Host ("  给慢节点的流量 从 {0:P1} 降到 {1:P1}（理想值取决于快慢比）" -f $bSlow, $gSlow)

$outPath = "$ArtifactsDir/p5_hetero_result.json"
@{
    generated_at = (Get-Date).ToString('o')
    rate         = $Rate
    fast_base_ms = $FastBaseMs
    slow_base_ms = $SlowBaseMs
    rounds       = $Rounds
    per_round    = $rows
    summary      = @{
        baseline_p99_mean = $bP99
        gateway_p99_mean  = $gP99
        p99_reduction_pct = $improve
        baseline_slow_share = $bSlow
        gateway_slow_share  = $gSlow
    }
} | ConvertTo-Json -Depth 8 | Set-Content -Path $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan
