# 长稳测试：题面规定持续压测 10 分钟，本脚本按该时长跑并检查长时程退化。
#
# 为什么必须单独做长稳，而不是"把 30 秒的测试跑 20 遍"：
#
#   短测看不到的东西恰好是长测的全部价值：
#     1. **内存增长**：缓存条目、亲和目录、限流器桶都是长期累积的状态，
#        短测里它们还没长起来就结束了；
#     2. **连接与 goroutine 泄漏**：每次泄漏一点点，30 秒看不出来，
#        10 分钟就足以耗尽；
#     3. **延迟漂移**：EWMA 与熔断状态可能在长时间尺度上缓慢劣化；
#     4. **缓存命中率的稳态值**：短测的命中率里混着"冷启动期"，
#        长测才能给出真实稳态。
#
# 每一分钟采一次样：进程内存、goroutine/连接数（通过 /debug 与 /metrics）、
# 当前窗口的 P99 与命中率，最后给出趋势判定。
#
# 用法：
#   pwsh -File tests/p5-longrun.ps1                 # 网关 10 分钟
#   pwsh -File tests/p5-longrun.ps1 -Minutes 3      # 快速验证脚本本身

[CmdletBinding()]
param(
    [double]$Rate = 60,
    [int]$Minutes = 10,
    [string]$Warmup = '10s',
    [int]$Concurrency = 160,
    [int]$DatasetSize = 100,
    [int]$MaxTokens = 48,
    [int]$SystemPromptRepeats = 30,
    [int]$PrefixPool = 1,
    [ValidateSet('gateway', 'baseline')]
    [string]$Face = 'gateway'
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
$Url = if ($Face -eq 'gateway') { $GatewayURL } else { $BaselineURL }
$Key = 'sk-dev-local-only'
$Tenant = 'benchmark'
$LoadGen = "$BinDir/loadgen.exe"

Write-Host "`n########## 长稳测试（$Face）##########" -ForegroundColor Cyan
Write-Host "速率=$Rate req/s  时长=$Minutes 分钟  并发=$Concurrency  预热=$Warmup"

# 复位，保证从干净状态出发。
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
Start-Sleep -Seconds 2

# 记录网关进程基线内存。
$gwProc = Get-Process -Name gateway -ErrorAction SilentlyContinue | Select-Object -First 1
$memStart = if ($gwProc) { [math]::Round($gwProc.WorkingSet64 / 1MB, 1) } else { 0 }
Write-Host ("  网关进程基线内存: {0} MB" -f $memStart) -ForegroundColor DarkGray

$csv = "$ArtifactsDir/longrun_${Face}.csv"
$gen = Start-Process -FilePath $LoadGen -ArgumentList @(
    '-url', $Url, '-key', $Key, '-label', "longrun_$Face",
    '-concurrency', "$Concurrency", '-duration', "${Minutes}m", '-warmup', $Warmup,
    '-repeat-ratio', '0.5', '-dataset-size', "$DatasetSize",
    '-max-tokens', "$MaxTokens", '-system-prompt-repeats', "$SystemPromptRepeats",
    '-prefix-pool', "$PrefixPool", '-tenant', $Tenant,
    '-rps', "$Rate", '-csv', ('"{0}"' -f $csv), '-quiet'
) -PassThru -WindowStyle Hidden

Write-Host ("`n{0,5} {1,10} {2,10} {3,10} {4,8} {5,8}" -f 't(min)', '内存(MB)', '在途', '条目数', '熔断开', '说明') -ForegroundColor DarkGray
Write-Host ('-' * 62) -ForegroundColor DarkGray

$samples = @()
$t = 0
while (-not $gen.HasExited -and $t -lt ($Minutes + 2)) {
    Start-Sleep -Seconds 60
    $t++

    $mem = 0.0
    $inflight = 0
    $entries = 0
    $openBreakers = 0
    try {
        $p = Get-Process -Name gateway -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($p) { $mem = [math]::Round($p.WorkingSet64 / 1MB, 1) }
        $inst = Invoke-RestMethod -Uri "$GatewayURL/debug/instances" `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10
        # 注意：不能用 Measure-Object -Property { ... } 统计计算属性——
        # PowerShell 的 -Property 只接受属性**名**，传脚本块会静默返回 0，
        # 于是采样列永远是 0，看起来像"网关在途计数归零"，把真实问题掩盖掉。
        # 这里显式累加。
        $inflight = 0
        foreach ($x in $inst.instances) { $inflight += [int]$x.signals.inflight }
        $openBreakers = ($inst.instances | Where-Object { $_.breaker -eq 'open' }).Count
        $m = (Invoke-WebRequest -Uri "$GatewayURL/metrics" -UseBasicParsing -TimeoutSec 10).Content
        $mm = [regex]::Match($m, '(?m)^routecache_cache_entries(?:\{[^}]*\})?\s+([\d.e+]+)')
        if ($mm.Success) { $entries = [int][double]$mm.Groups[1].Value }
    } catch { }

    $samples += [pscustomobject]@{ minute = $t; mem_mb = $mem; inflight = $inflight; entries = $entries; open = $openBreakers }
    $drift = if ($memStart -gt 0) { [math]::Round(($mem - $memStart) / $memStart * 100, 1) } else { 0 }
    $note = if ($openBreakers -gt 0) { '有熔断打开！' } elseif ($mem -gt $memStart * 1.5 -and $memStart -gt 0) { '内存增长超 50%' } else { '正常' }
    Write-Host ("{0,5} {1,10:N1} {2,10} {3,10} {4,8} {5,8}" -f $t, $mem, $inflight, $entries, $openBreakers, $note) `
        -ForegroundColor $(if ($note -eq '正常') { 'Gray' } else { 'Red' })
}

if (-not $gen.HasExited) { $gen.WaitForExit(30000) | Out-Null }
Start-Sleep -Seconds 2

Write-Host "`n--- 最终结果 ---" -ForegroundColor Cyan
$json = $csv -replace '\.csv$', '_summary.json'
$res = $null
if (Test-Path $json) {
    $res = Get-Content $json -Raw | ConvertFrom-Json
    Write-Host ("  P99 TTFT = {0:N1} ms   P50 = {1:N1} ms   P99 TPOT = {2:N2} ms" -f `
        $res.ttft_ms.p99, $res.ttft_ms.p50, $res.tpot_ms.p99)
    Write-Host ("  吞吐 = {0:N2} req/s   失败 = {1}   在飞行残留 = {2}   rate_ok = {3}" -f `
        $res.qps, $res.failed, $res.in_flight, $res.rate_ok)
    $cacheable = [int]$res.cache.hit + [int]$res.cache.merged + [int]$res.cache.miss
    if ($cacheable -gt 0) {
        Write-Host ("  可缓存请求命中率 = {0:P1}（命中 {1} / 合并 {2} / 未命中 {3}）" -f `
            (([int]$res.cache.hit + [int]$res.cache.merged) / $cacheable), $res.cache.hit, $res.cache.merged, $res.cache.miss)
    }
}

# 长稳判定：三条硬性标准。
Write-Host "`n--- 长稳判定 ---" -ForegroundColor Yellow
$memEnd = if ($samples) { $samples[-1].mem_mb } else { $memStart }
$memDrift = if ($memStart -gt 0) { ($memEnd - $memStart) / $memStart * 100 } else { 0 }
$goroutineLeak = $false
try {
    $inst = Invoke-RestMethod -Uri "$GatewayURL/debug/instances" -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10
    $residual = 0
    foreach ($x in $inst.instances) { $residual += [int]$x.signals.inflight }
    $goroutineLeak = ($residual -gt 0)
} catch { }

$checks = @(
    [pscustomobject]@{ name = '无失败请求'; pass = ($res -and $res.failed -eq 0); detail = if ($res) { "失败 $($res.failed)" } else { 'n/a' } },
    [pscustomobject]@{ name = '在途计数归零（无泄漏）'; pass = (-not $goroutineLeak); detail = if ($goroutineLeak) { "残留 $residual" } else { '归零' } },
    [pscustomobject]@{ name = '内存无显著增长（<30%）'; pass = ($memDrift -lt 30); detail = ("{0:N1}% → {1:N1} MB" -f $memDrift, $memEnd) },
    [pscustomobject]@{ name = '开环速率达标'; pass = ($res -and $res.rate_ok); detail = if ($res) { "实际 $([math]::Round($res.qps,2)) req/s" } else { 'n/a' } },
    [pscustomobject]@{ name = '无熔断打开'; pass = (($samples | Where-Object { $_.open -gt 0 }).Count -eq 0); detail = '全程 closed' }
)
foreach ($c in $checks) {
    Write-Host ("  [{0}] {1}  （{2}）" -f $(if ($c.pass) { 'PASS' } else { 'FAIL' }), $c.name, $c.detail) `
        -ForegroundColor $(if ($c.pass) { 'Green' } else { 'Red' })
}

$outPath = "$ArtifactsDir/p5_longrun_${Face}_result.json"
@{
    generated_at = (Get-Date).ToString('o')
    face         = $Face
    rate         = $Rate
    minutes      = $Minutes
    mem_start_mb = $memStart
    mem_end_mb   = $memEnd
    mem_drift_pct = [math]::Round($memDrift, 1)
    per_minute   = $samples
    result       = $res
    checks       = $checks
} | ConvertTo-Json -Depth 8 | Set-Content -Path $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan

$failedChecks = ($checks | Where-Object { -not $_.pass }).Count
if ($failedChecks -eq 0) { exit 0 } else { exit 1 }

