# 对照实验驱动：按赛题"开启网关优化 vs 直连后端（Baseline）"的要求做 A/B 对比。
#
# 实验设计要点（这些都直接决定结论是否站得住脚）：
#
# 1. **两个后端实例参数完全一致**。若一个快一个慢，网关的动态调度会天然
#    占优（它会把流量偏向快节点），而 Baseline 的轮询不会。那样测出的
#    "提升"里混进了"调度选得更聪明"的贡献，无法说明缓存本身的作用。
#    本脚本默认先把两实例调成相同参数，让差异只剩缓存。
#
# 2. **同一份请求流**。重复请求集合与比例固定（赛题规定 50% + 50%），
#    因此两个面处理的是同一分布、同一数量的请求。
#
# 3. **多轮交替执行**。先 B 后 G、再先 G 后 B，抵消系统状态漂移
#    （缓存预热、连接池、机器温度）带来的系统性偏差。
#
# 4. **报告三轮的均值与波动**，而不是只报最好的一轮。
#
# 用法：
#   pwsh -File tests/p5-benchmark.ps1
#   pwsh -File tests/p5-benchmark.ps1 -Duration 60s -Concurrency 8 -Rounds 3

[CmdletBinding()]
param(
    [int]$Concurrency = 8,
    [string]$Duration = '30s',
    [string]$Warmup = '8s',
    [int]$Rounds = 3,
    [int]$DatasetSize = 100,
    [int]$MaxTokens = 48,
    [int]$SystemPromptRepeats = 30,
    # 开环模式：固定总请求速率（req/s）。0 表示闭环模式（固定并发）。
    #
    # 对照实验应当用开环。闭环下"网关更快"会让它在同样时长内发出更多请求，
    # 后端因此承压更重、P99 更差——"吞吐提升"与"延迟改善"互相干扰，
    # 无法回答"缓存是否降低了首字延迟"。
    [double]$Rate = 0,
    [switch]$SkipEqualize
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
$LoadGen = "$BinDir/loadgen.exe"
# 参与对照的后端实例端口，用于每轮复位。
$MockPorts = @(9001, 9002)

# 让压测流量不受限流影响。
$Tenant = 'benchmark'

Write-Host "`n########## P5 对照压测：网关 vs 直连 Baseline ##########" -ForegroundColor Cyan
if ($Rate -gt 0) {
    Write-Host "负载模式: 开环（固定总速率 $Rate req/s）" -ForegroundColor Green
    Write-Host "  两个面在相同时长内接受相同数量的请求，延迟差异可干净归因于被测系统。"
} else {
    Write-Host "负载模式: 闭环（固定并发 $Concurrency）" -ForegroundColor Yellow
    Write-Host "  注意：闭环下'网关更快'会导致它发出更多请求，后端承压更重，" -ForegroundColor Yellow
    Write-Host "  '吞吐提升'与'延迟改善'互相干扰。做延迟对照请加 -Rate。" -ForegroundColor Yellow
}
Write-Host "并发=$Concurrency  单轮时长=$Duration  预热=$Warmup  轮数=$Rounds"
Write-Host "重复请求占比=50%  重复集合大小=$DatasetSize  最大输出=$MaxTokens tokens"

# ---- 前置检查 ----
foreach ($pair in @(@('网关', $GatewayURL), @('Baseline', $BaselineURL))) {
    try {
        Invoke-RestMethod -Uri "$($pair[1])/healthz" -TimeoutSec 5 | Out-Null
        Write-Host ("  [OK] {0} 就绪: {1}" -f $pair[0], $pair[1]) -ForegroundColor Green
    } catch {
        Write-Host ("  [FAIL] {0} 未就绪: {1}" -f $pair[0], $pair[1]) -ForegroundColor Red
        exit 1
    }
}
if (-not (Test-Path $LoadGen)) {
    Write-Host "缺少 $LoadGen，请先执行 go build -o $BinDir/loadgen.exe maas-smart-gateway/tools/loadgen" -ForegroundColor Red
    exit 1
}

# ---- 实例参数对齐 ----
# 这一步是实验有效性的前提，因此放在最前面并显式打印。
if (-not $SkipEqualize) {
    Write-Host "`n[对齐实例参数] 把两个后端调成相同参数（隔离缓存的作用）..." -ForegroundColor Yellow
    foreach ($port in 9001, 9002) {
        try {
            $r = Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/config?baseLatencyMs=120&tpotMs=8" -f $port) `
                -Method POST -TimeoutSec 10
            Write-Host ("  :{0} base={1}ms tpot={2}ms" -f $port, $r.base_latency_ms, $r.tpot_ms) -ForegroundColor DarkGray
        } catch {
            Write-Host ("  :{0} 调整失败: {1}" -f $port, $_.Exception.Message) -ForegroundColor Red
        }
    }
    # 让调度器的 EWMA 收敛到新参数。
    Start-Sleep -Seconds 8
}

# ---- 恢复所有实例健康（清除历史熔断残留）----
Write-Host "`n[清理状态] 恢复实例健康、确认无熔断残留..." -ForegroundColor Yellow
foreach ($port in 9001, 9002) {
    try { Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/up" -f $port) -Method POST -TimeoutSec 10 | Out-Null } catch { }
}
Start-Sleep -Seconds 12  # 等健康探测与半开恢复
$inst = Invoke-RestMethod -Uri "$GatewayURL/debug/instances" -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10
$openCount = ($inst.instances | Where-Object { $_.breaker -eq 'open' }).Count
Write-Host ("  熔断打开的实例数: {0}" -f $openCount) -ForegroundColor DarkGray

# 清空缓存，保证两个面从同一起点开始。
#
# 必须显式清空而不是等自然过期：L2 的 TTL 是 30 分钟，等不起；
# 而且不清空的话，Gateway 的第一轮会命中上一轮遗留的条目，
# 命中率虚高，与 Baseline 不可比。
function Reset-Cache {
    $ok = $true
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    } catch {
        Write-Host ("  缓存清空失败: {0}" -f $_.Exception.Message) -ForegroundColor Red
        $ok = $false
    }
    # 同时复位实例状态（EWMA / 熔断 / 在途计数）。
    #
    # 为什么必须复位：连续多轮测量时，上一轮若把某个实例的 EWMA 推高、
    # 或触发过熔断、或泄漏了在途计数，下一轮就不是从同一基线出发。
    # 实测中出现过第 2/3 轮吞吐掉到 1.8 req/s、失败 62 次的情况，
    # 而第 1 轮（干净状态）是正常的。
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    } catch {
        Write-Host ("  实例状态复位失败: {0}" -f $_.Exception.Message) -ForegroundColor Red
        $ok = $false
    }
    return $ok
}
Reset-Cache | Out-Null
Write-Host "  缓存已清空。" -ForegroundColor DarkGray

# 复位后端实例的统计与并发计数。
#
# 为什么必需：Baseline 先跑会把两个 mock 压到饱和、累积大量计数；
# 紧接着 Gateway 才开始，两者的初始后端状态不同，
# 测出的差异里会混进"初始状态差"而不是网关能力差。
#
# 实测证据：同一配置下，
#   单独跑 Gateway（后端刚启动、干净）  → P99 724ms（优于 Baseline 830ms）
#   紧跟 Baseline 之后跑                → P99 1270ms（劣于 Baseline）
# 差异全部来自编排，而不是网关本身。
function Reset-Mocks {
    $ok = $true
    foreach ($port in $MockPorts) {
        try {
            Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/reset" -f $port) `
                -Method POST -TimeoutSec 10 | Out-Null
        } catch {
            Write-Host ("  mock :{0} 复位失败: {1}" -f $port, $_.Exception.Message) -ForegroundColor DarkYellow
            $ok = $false
        }
    }
    # 复位后给一点时间让在途请求彻底结束，避免 409 拒绝影响下一轮。
    Start-Sleep -Milliseconds 500
    return $ok
}

function Invoke-Run([string]$Label, [string]$URL) {
    $csv = "$ArtifactsDir/p5_{0}.csv" -f $Label
    $args = @(
        '-url', $URL,
        '-key', $Key,
        '-label', $Label,
        '-concurrency', $Concurrency,
        '-duration', $Duration,
        '-warmup', $Warmup,
        '-repeat-ratio', '0.5',
        '-dataset-size', $DatasetSize,
        '-max-tokens', $MaxTokens,
        '-system-prompt-repeats', $SystemPromptRepeats,
        '-tenant', $Tenant,
        '-csv', $csv,
        '-quiet'
    )
    if ($Rate -gt 0) {
        $args += @('-rps', "$Rate")
    }
    & $LoadGen @args 2>&1 | Out-Null

    $json = [System.IO.Path]::ChangeExtension($csv, $null) + '_summary.json'
    $json = $csv -replace '\.csv$', '_summary.json'
    if (-not (Test-Path $json)) { throw "缺少汇总文件 $json" }

    return Get-Content $json -Raw | ConvertFrom-Json
}

# ---- 多轮交替执行 ----
$results = @()
for ($round = 1; $round -le $Rounds; $round++) {
    Write-Host "`n===== 第 $round / $Rounds 轮 =====" -ForegroundColor Yellow

    # 交替顺序：奇数轮先 Baseline，偶数轮先 Gateway。
    # 这样任何随时间漂移的因素（机器升温、后台任务）都会均摊到两边。
    if ($round % 2 -eq 1) {
        $order = @(@('baseline', $BaselineURL), @('gateway', $GatewayURL))
    } else {
        $order = @(@('gateway', $GatewayURL), @('baseline', $BaselineURL))
    }

    foreach ($item in $order) {
        $name = $item[0]; $url = $item[1]
        $label = "{0}_r{1}" -f $name, $round

        # 每个面开跑前都把后端与网关状态复位到同一基线。
        # 这一步是实验有效性的前提：不复位则两个面的初始状态不同，
        # 差异无法归因。
        Reset-Mocks | Out-Null
        if ($name -eq 'gateway') {
            Reset-Cache | Out-Null
        }
        Start-Sleep -Seconds 2

        Write-Host ("  运行 {0} ..." -f $label) -ForegroundColor DarkGray
        $res = Invoke-Run -Label $label -URL $url
        $results += [pscustomobject]@{
            round    = $round
            face     = $name
            ttft_p99 = [double]$res.ttft_ms.p99
            ttft_p50 = [double]$res.ttft_ms.p50
            ttft_mean= [double]$res.ttft_ms.mean
            tpot_p99 = [double]$res.tpot_ms.p99
            tpot_mean= [double]$res.tpot_ms.mean
            qps      = [double]$res.qps
            tokens   = [double]$res.tokens_per_sec
            hit      = [int]$res.cache.hit
            merged   = [int]$res.cache.merged
            miss     = [int]$res.cache.miss
            bypass   = [int]$res.cache.bypass
            failed   = [int]$res.failed
            total    = [int]$res.total
            repeat_p99 = [double]$res.by_kind.repeat_ttft_p99
            new_p99    = [double]$res.by_kind.new_ttft_p99
        }
    }
}

# ---- 汇总 ----
Write-Host "`n########## 结果汇总 ##########" -ForegroundColor Cyan

$base = $results | Where-Object { $_.face -eq 'baseline' }
$gate = $results | Where-Object { $_.face -eq 'gateway' }

function Stat($rows, [string]$field) {
    $vals = $rows | ForEach-Object { $_."$field" }
    $m = ($vals | Measure-Object -Average).Average
    $mn = ($vals | Measure-Object -Minimum).Minimum
    $mx = ($vals | Measure-Object -Maximum).Maximum
    return @{ mean = $m; min = $mn; max = $mx; vals = $vals }
}

Write-Host "`n--- 每轮明细 ---" -ForegroundColor Yellow
$results | Sort-Object round, face | Format-Table round, face, ttft_p99, tpot_p99, qps, hit, miss, bypass, failed -AutoSize

$bP99 = Stat $base 'ttft_p99'
$gP99 = Stat $gate 'ttft_p99'
$bQPS = Stat $base 'qps'
$gQPS = Stat $gate 'qps'
$bTpot = Stat $base 'tpot_p99'
$gTpot = Stat $gate 'tpot_p99'

Write-Host "--- 汇总对比（多轮均值）---" -ForegroundColor Yellow
Write-Host ("  P99 TTFT   Baseline = {0,8:N1} ms   Gateway = {1,8:N1} ms" -f $bP99.mean, $gP99.mean)
Write-Host ("  P99 TPOT   Baseline = {0,8:N2} ms   Gateway = {1,8:N2} ms" -f $bTpot.mean, $gTpot.mean)
Write-Host ("  吞吐       Baseline = {0,8:N2} req/s Gateway = {1,8:N2} req/s" -f $bQPS.mean, $gQPS.mean)

$improve = if ($bP99.mean -gt 0) { ($bP99.mean - $gP99.mean) / $bP99.mean * 100 } else { 0 }
$tpotImprove = if ($bTpot.mean -gt 0) { ($bTpot.mean - $gTpot.mean) / $bTpot.mean * 100 } else { 0 }
$qpsImprove = if ($bQPS.mean -gt 0) { ($gQPS.mean - $bQPS.mean) / $bQPS.mean * 100 } else { 0 }

Write-Host "`n--- 优化效果 ---" -ForegroundColor Yellow
Write-Host ("  P99 TTFT 降低率 = {0,6:N1}%   （题面卓越档 ≥30%）" -f $improve) -ForegroundColor $(if ($improve -ge 30) { 'Green' } else { 'Yellow' })
Write-Host ("  P99 TPOT 降低率 = {0,6:N1}%   （题面卓越档 ≥20%）" -f $tpotImprove) -ForegroundColor $(if ($tpotImprove -ge 20) { 'Green' } else { 'Yellow' })
Write-Host ("  吞吐提升率     = {0,6:N1}%" -f $qpsImprove)

Write-Host ("`n  波动范围（说明结论是否稳定）:") -ForegroundColor DarkGray
Write-Host ("    Baseline P99 TTFT: {0:N1} ~ {1:N1} ms" -f $bP99.min, $bP99.max) -ForegroundColor DarkGray
Write-Host ("    Gateway  P99 TTFT: {0:N1} ~ {1:N1} ms" -f $gP99.min, $gP99.max) -ForegroundColor DarkGray

# 缓存命中情况
$gHit = ($gate | Measure-Object -Property hit -Sum).Sum
$gMiss = ($gate | Measure-Object -Property miss -Sum).Sum
$gMerged = ($gate | Measure-Object -Property merged -Sum).Sum
$gBypass = ($gate | Measure-Object -Property bypass -Sum).Sum
$cacheable = $gHit + $gMiss + $gMerged
Write-Host "`n--- 缓存效果（Gateway 三轮合计）---" -ForegroundColor Yellow
Write-Host ("  命中={0}  合并={1}  未命中={2}  绕过={3}" -f $gHit, $gMerged, $gMiss, $gBypass)
if ($cacheable -gt 0) {
    Write-Host ("  可缓存请求命中率 = {0:N1}%" -f (100 * ($gHit + $gMerged) / $cacheable)) -ForegroundColor Green
}

# ---- 落盘 ----
$out = @{
    generated_at  = (Get-Date).ToString('o')
    concurrency   = $Concurrency
    rate          = $Rate
    mode          = $(if ($Rate -gt 0) { 'open' } else { 'closed' })
    duration      = $Duration
    rounds        = $Rounds
    dataset_size  = $DatasetSize
    max_tokens    = $MaxTokens
    sys_repeats   = $SystemPromptRepeats
    per_round     = $results
    summary       = @{
        baseline_ttft_p99_mean = $bP99.mean
        gateway_ttft_p99_mean  = $gP99.mean
        baseline_tpot_p99_mean = $bTpot.mean
        gateway_tpot_p99_mean  = $gTpot.mean
        baseline_qps_mean      = $bQPS.mean
        gateway_qps_mean       = $gQPS.mean
        ttft_reduction_pct     = $improve
        tpot_reduction_pct     = $tpotImprove
        qps_gain_pct           = $qpsImprove
        cache_hit              = $gHit
        cache_merged           = $gMerged
        cache_miss             = $gMiss
        cache_bypass           = $gBypass
    }
}
$outPath = "$ArtifactsDir/p5_benchmark_result.json"
$out | ConvertTo-Json -Depth 8 | Set-Content -Path $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan
Write-Host "原始数据: artifacts/p5_baseline_r*_*.csv, artifacts/p5_gateway_r*_*.csv" -ForegroundColor Cyan

exit 0
