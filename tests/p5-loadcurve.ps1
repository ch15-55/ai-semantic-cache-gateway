# 负载扫描：找出 Baseline 的饱和拐点，并给出完整的"速率—延迟"曲线。
#
# 为什么必须要这一步，而不能只跑一个速率：
#
#   整答缓存的收益机制是"让后端少干一半活"。当后端还有余量时，
#   少干一半活对 P99 **没有任何影响**——命中缓存的请求整批落在
#   P99 分位点以下。只有后端进入排队区后，少一半在途才会少一半排队，
#   收益才开始出现，而且是超线性的。
#
#   因此"网关比直连快多少"这个问题**没有单一答案**，它随负载变化。
#   只报一个速率的数据等于隐瞒了结论的适用条件。
#   本脚本扫一整条曲线，让适用条件直接可见。
#
# 实验规范（与 p5-benchmark.ps1 一致，保证数据可横向比较）：
#   1. 两个后端实例参数**完全对齐**（否则动态调度会白捡便宜）；
#   2. 每个数据点在**完整的复位**之后单独运行（缓存/实例状态/后端计数）；
#   3. 开环固定速率，并用 rate_ok 校验实际派发速率真的达到了设定值
#      （worker 数不足会静默截断速率，使两个面收到不同数量的请求）；
#   4. 同一速率下 Baseline 与 Gateway 交替执行，抵消时间漂移。
#
# 用法：
#   pwsh -File tests/p5-loadcurve.ps1
#   pwsh -File tests/p5-loadcurve.ps1 -Rates 30,40,50,60,70

[CmdletBinding()]
param(
    # 用字符串而不是 double[] 接收速率列表。
    #
    # 原因：`pwsh -File script.ps1 -Rates 30,40,50` 不会把逗号分隔的值拆成数组，
    # 而是整体当成一个字符串 "3040506070" 传给参数，再转换就报
    # "Value was either too large or too small for an Int32"。
    # 内部自己 split 可以避免这个坑，也让脚本既能被 -File 调用、
    # 也能被点源调用（两种方式行为一致）。
    [string]$Rates = '30,40,50,60',
    [string]$Duration = '20s',
    [string]$Warmup = '5s',
    [int]$Repeats = 2,
    [int]$Concurrency = 160,
    [int]$DatasetSize = 100,
    [int]$MaxTokens = 48,
    [int]$SystemPromptRepeats = 30,
    [int]$PrefixPool = 1
)

# 解析速率列表，忽略空项与非法项。
$RateList = @()
foreach ($part in $Rates.Split(',')) {
    $t = $part.Trim()
    if ($t -eq '') { continue }
    $v = 0.0
    if (-not [double]::TryParse($t, [ref]$v)) {
        Write-Host "无法解析速率 '$t'，已忽略" -ForegroundColor Red
        continue
    }
    $RateList += $v
}
if ($RateList.Count -eq 0) { throw "速率列表为空" }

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

Write-Host "`n########## 负载扫描：Baseline vs 网关 ##########" -ForegroundColor Cyan
Write-Host "速率集合: $($RateList -join ', ') req/s   单点=$Duration  重复=$Repeats 次"
Write-Host "并发(worker)=$Concurrency  前缀池=$PrefixPool"

foreach ($pair in @(@('网关', $GatewayURL), @('Baseline', $BaselineURL))) {
    try {
        Invoke-RestMethod -Uri "$($pair[1])/healthz" -TimeoutSec 5 | Out-Null
        Write-Host ("  [OK] {0} 就绪" -f $pair[0]) -ForegroundColor Green
    } catch {
        Write-Host ("  [FAIL] {0} 未就绪: {1}" -f $pair[0], $pair[1]) -ForegroundColor Red
        exit 1
    }
}

Write-Host "`n[对齐实例参数] 把两个后端调成相同参数（隔离缓存的作用）..." -ForegroundColor Yellow
foreach ($port in 9001, 9002) {
    $r = Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/config?baseLatencyMs=120&tpotMs=8" -f $port) `
        -Method POST -TimeoutSec 10
    Write-Host ("  :{0} base={1}ms tpot={2}ms" -f $port, $r.base_latency_ms, $r.tpot_ms) -ForegroundColor DarkGray
}
Start-Sleep -Seconds 6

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

$rows = @()
foreach ($rate in $RateList) {
    Write-Host "`n===== 速率 $rate req/s =====" -ForegroundColor Yellow
    for ($rep = 1; $rep -le $Repeats; $rep++) {
        # 交替顺序：第 1 次先 Baseline，第 2 次先 Gateway。
        if ($rep % 2 -eq 1) {
            $order = @(@('baseline', $BaselineURL), @('gateway', $GatewayURL))
        } else {
            $order = @(@('gateway', $GatewayURL), @('baseline', $BaselineURL))
        }
        foreach ($item in $order) {
            $name = $item[0]; $url = $item[1]
            Reset-All
            Start-Sleep -Milliseconds 800
            $csv = "$ArtifactsDir/curve_${name}_{0}_r{1}.csv" -f ([int]$rate), $rep
            & $LoadGen -url $url -key $Key -label "curve_${name}_$([int]$rate)_r$rep" `
                -concurrency $Concurrency -duration $Duration -warmup $Warmup `
                -repeat-ratio 0.5 -dataset-size $DatasetSize -max-tokens $MaxTokens `
                -system-prompt-repeats $SystemPromptRepeats -prefix-pool $PrefixPool `
                -tenant $Tenant -rps $rate -csv $csv -quiet 2>&1 | Out-Null
            $j = Get-Content ($csv -replace '\.csv$', '_summary.json') -Raw | ConvertFrom-Json
            $rows += [pscustomobject]@{
                rate     = $rate
                rep      = $rep
                face     = $name
                p50      = [double]$j.ttft_ms.p50
                p99      = [double]$j.ttft_ms.p99
                mean     = [double]$j.ttft_ms.mean
                qps      = [double]$j.qps
                rate_ok  = [bool]$j.rate_ok
                failed   = [int]$j.failed
                hit      = [int]$j.cache.hit
                miss     = [int]$j.cache.miss
                bypass   = [int]$j.cache.bypass
            }
            Write-Host ("  {0,-8} r{1}  P50={2,7:N1}  P99={3,7:N1}  mean={4,6:N1}  {5,6:N2} req/s  rate_ok={6}  失败={7}" -f `
                $name, $rep, $j.ttft_ms.p50, $j.ttft_ms.p99, $j.ttft_ms.mean, $j.qps, $j.rate_ok, $j.failed) `
                -ForegroundColor $(if ($name -eq 'gateway') { 'Green' } else { 'Gray' })
        }
    }
}

Write-Host "`n########## 曲线汇总（各速率多轮均值）##########" -ForegroundColor Cyan
$summary = $rows | Group-Object rate, face | ForEach-Object {
    $g = $_.Group
    [pscustomobject]@{
        rate    = $g[0].rate
        face    = $g[0].face
        p50     = [math]::Round(($g | Measure-Object -Property p50 -Average).Average, 1)
        p99     = [math]::Round(($g | Measure-Object -Property p99 -Average).Average, 1)
        mean    = [math]::Round(($g | Measure-Object -Property mean -Average).Average, 1)
        qps     = [math]::Round(($g | Measure-Object -Property qps -Average).Average, 2)
        rate_ok = -not ($g | Where-Object { -not $_.rate_ok })
        failed  = ($g | Measure-Object -Property failed -Sum).Sum
    }
} | Sort-Object rate, face
$summary | Format-Table -AutoSize

Write-Host "--- 各速率的 P99 对比 ---" -ForegroundColor Yellow
Write-Host ("{0,8} {1,12} {2,12} {3,10}" -f '速率', 'Baseline P99', '网关 P99', '降低率')
foreach ($rate in $RateList) {
    $b = $summary | Where-Object { $_.rate -eq $rate -and $_.face -eq 'baseline' } | Select-Object -First 1
    $g = $summary | Where-Object { $_.rate -eq $rate -and $_.face -eq 'gateway' } | Select-Object -First 1
    if (-not $b -or -not $g) { continue }
    [double]$bp = $b.p99
    [double]$gp = $g.p99
    $imp = if ($bp -gt 0) { [math]::Round(($bp - $gp) / $bp * 100, 1) } else { 0 }
    $mark = if ($imp -ge 30) { ' ← 达到卓越档(≥30%)' } elseif ($imp -gt 5) { '' } else { ' （后端未饱和）' }
    Write-Host ("{0,8:N0} {1,12:N1} {2,12:N1} {3,9:N1}%{4}" -f $rate, $bp, $gp, $imp, $mark) `
        -ForegroundColor $(if ($imp -ge 30) { 'Green' } else { 'Gray' })
}

$outPath = "$ArtifactsDir/p5_loadcurve_result.json"
@{
    generated_at = (Get-Date).ToString('o')
    duration     = $Duration
    repeats      = $Repeats
    concurrency  = $Concurrency
    prefix_pool  = $PrefixPool
    rates        = $RateList
    per_run      = $rows
    summary      = $summary
} | ConvertTo-Json -Depth 8 | Set-Content -Path $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan

