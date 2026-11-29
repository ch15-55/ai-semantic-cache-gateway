# 前缀亲和消融：验证"把同前缀请求送回同一实例"是否真的降低了 prefill 开销。
#
# 为什么必须专门做这个实验、而且要改压测负载：
#
#   前缀亲和的收益来自"实例已经算过这段前缀的 KV，下一个同前缀请求
#   只需 prefill 新增部分"。要看到这个收益，实验必须同时满足两个条件：
#
#     1. **负载里有多个不同的前缀**。若整个压测只有一个前缀，
#        每个实例服务过一次之后就都记住了它，亲和做得好与坏没有区别。
#        实测过这一点：单前缀下开启亲和 P99 479ms、关闭 451.7ms，
#        差异在噪声内——**用单前缀负载评估前缀亲和是无效实验**。
#     2. **后端必须真的建模 KV 复用**。mock 若不区分"见过/没见过该前缀"，
#        则任何亲和策略都不可能有收益。
#
#   因此本脚本用 -prefix-pool 8 构造 8 个不同前缀，
#   并用 mock 的 prefix_cache 命中率作为**机制指标**（而不只看延迟）。
#
# 变量隔离：
#   - 缓存（整答缓存）**关闭**：否则重复请求被缓存直接返回，根本到不了后端，
#     前缀亲和的机制被短路，测出来又是"没有差别"。
#   - 两个面只差 prefix.enabled 一个开关，配置文件逐字相同。
#   - 开环固定速率，两面速率相等才有效。
#
# 用法：
#   pwsh -File tests/p5-affinity.ps1 -Rate 30 -Rounds 3

[CmdletBinding()]
param(
    [double]$Rate = 30,
    [string]$Duration = '30s',
    [string]$Warmup = '5s',
    [int]$Rounds = 3,
    [int]$Concurrency = 128,
    [int]$PrefixPool = 8,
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
$Key = 'sk-dev-local-only'
$Tenant = 'benchmark'
$LoadGen = "$BinDir/loadgen.exe"

# 两个面：只差 prefix.enabled。缓存都关闭。
$Faces = @(
    [pscustomobject]@{ Name = 'noaff';   Config = "$ConfigDir/config.routingonly.yaml"; Desc = '亲和关（缓存也关）' }
    [pscustomobject]@{ Name = 'withaff'; Config = "$ConfigDir/config.nocache.yaml";     Desc = '亲和开（缓存关）' }
)

Write-Host "`n########## 前缀亲和消融 ##########" -ForegroundColor Cyan
Write-Host "速率=$Rate req/s  单轮=$Duration  轮数=$Rounds  前缀池=$PrefixPool`n"

function Get-PrefixMetrics {
    # 汇总两个实例的前缀缓存命中与查询数。
    $hits = 0; $queries = 0
    foreach ($port in 9001, 9002) {
        $raw = (Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/metrics" -f $port) -TimeoutSec 10 -UseBasicParsing).Content
        $mh = [regex]::Match($raw, 'vllm:prefix_cache_hits_total\{[^}]*\}\s+(\d+)')
        $mq = [regex]::Match($raw, 'vllm:prefix_cache_queries_total\{[^}]*\}\s+(\d+)')
        if ($mh.Success) { $hits += [int64]$mh.Groups[1].Value }
        if ($mq.Success) { $queries += [int64]$mq.Groups[1].Value }
    }
    return [pscustomobject]@{ hits = $hits; queries = $queries }
}

function Restart-Gateway {
    param([string]$ConfigPath)
    $gw = Get-Process -Name gateway -ErrorAction SilentlyContinue
    if ($gw) { Stop-Process -Id $gw.Id -Force; Start-Sleep -Milliseconds 900 }
    Start-Process -FilePath (Join-Path $BinDir 'gateway.exe') `
        -ArgumentList '-config', ('"{0}"' -f $ConfigPath) `
        -WorkingDirectory $RepoRoot -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $ArtifactsDir 'gw_affinity_out.log') `
        -RedirectStandardError (Join-Path $ArtifactsDir 'gw_affinity_dbg.log')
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
        # /admin/reset 会同时清空 KV 前缀缓存本身与命中统计，
        # 避免上一个面预热过的前缀被下一个面白捡。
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
foreach ($face in $Faces) {
    Write-Host "===== $($face.Name)：$($face.Desc) =====" -ForegroundColor Yellow
    if (-not (Restart-Gateway -ConfigPath $face.Config)) {
        Write-Host "  网关启动失败，跳过" -ForegroundColor Red
        continue
    }

    for ($round = 1; $round -le $Rounds; $round++) {
        Reset-All
        Start-Sleep -Seconds 1
        $before = Get-PrefixMetrics

        $csv = "$ArtifactsDir/affinity_$($face.Name)_r$round.csv"
        & $LoadGen -url $GatewayURL -key $Key -label "affinity_$($face.Name)_r$round" `
            -concurrency $Concurrency -duration $Duration -warmup $Warmup `
            -repeat-ratio 0.5 -dataset-size $DatasetSize -max-tokens $MaxTokens `
            -system-prompt-repeats $SystemPromptRepeats -prefix-pool $PrefixPool `
            -tenant $Tenant -rps $Rate -csv $csv -quiet 2>&1 | Out-Null

        $j = Get-Content ($csv -replace '\.csv$', '_summary.json') -Raw | ConvertFrom-Json
        $after = Get-PrefixMetrics
        $dh = $after.hits - $before.hits
        $dq = $after.queries - $before.queries
        $hitRate = if ($dq -gt 0) { $dh / $dq } else { 0 }

        $row = [pscustomobject]@{
            face       = $face.Name
            round      = $round
            p50        = [math]::Round([double]$j.ttft_ms.p50, 1)
            p99        = [math]::Round([double]$j.ttft_ms.p99, 1)
            mean       = [math]::Round([double]$j.ttft_ms.mean, 1)
            repeat_p99 = [math]::Round([double]$j.by_kind.repeat_ttft_p99, 1)
            new_p99    = [math]::Round([double]$j.by_kind.new_ttft_p99, 1)
            qps        = [math]::Round([double]$j.qps, 2)
            rate_ok    = $j.rate_ok
            prefix_hit = [math]::Round($hitRate, 4)
            queries    = [int]$dq
            failed     = [int]$j.failed
        }
        $rows += $row
        Write-Host ("  r{0}: 前缀命中率={1,6:P1}  mean={2,6:N1}  P50={3,7:N1}  P99={4,7:N1}  {5,6:N2} req/s  rate_ok={6}  失败={7}" -f `
            $round, $row.prefix_hit, $row.mean, $row.p50, $row.p99, $row.qps, $row.rate_ok, $row.failed) `
            -ForegroundColor $(if ($face.Name -eq 'withaff') { 'Green' } else { 'Gray' })
    }
}

Write-Host "`n########## 汇总 ##########" -ForegroundColor Cyan
$rows | Format-Table face, round, prefix_hit, mean, p50, p99, repeat_p99, new_p99, qps, rate_ok -AutoSize

$summary = $rows | Group-Object face | ForEach-Object {
    $g = $_.Group
    [pscustomobject]@{
        face       = $_.Name
        rounds     = $g.Count
        prefix_hit = [math]::Round(($g | Measure-Object -Property prefix_hit -Average).Average, 4)
        mean       = [math]::Round(($g | Measure-Object -Property mean -Average).Average, 1)
        p50        = [math]::Round(($g | Measure-Object -Property p50 -Average).Average, 1)
        p99        = [math]::Round(($g | Measure-Object -Property p99 -Average).Average, 1)
        repeat_p99 = [math]::Round(($g | Measure-Object -Property repeat_p99 -Average).Average, 1)
        qps        = [math]::Round(($g | Measure-Object -Property qps -Average).Average, 2)
        failed     = ($g | Measure-Object -Property failed -Sum).Sum
    }
}
$summary | Format-Table -AutoSize

$noaff = $summary | Where-Object { $_.face -eq 'noaff' } | Select-Object -First 1
$withaff = $summary | Where-Object { $_.face -eq 'withaff' } | Select-Object -First 1
if ($noaff -and $withaff) {
    # 先把要格式化的值取成纯量。
    #
    # PowerShell 的 -f 运算符在右侧是多元素数组时会**重复套用格式串**，
    # 生成一个字符串数组而不是一个字符串。之前直接写
    # `-f $noaff.prefix_hit, ...` 时，属性是集合，于是同一句话被打印了上百遍。
    # 先取纯量既避免了这个问题，也让脚本意图更清楚。
    [double]$noHit = $noaff.prefix_hit
    [double]$wiHit = $withaff.prefix_hit
    [double]$noMean = $noaff.mean
    [double]$wiMean = $withaff.mean
    $hitGain = [math]::Round(($wiHit - $noHit) * 100, 1)
    $meanGain = if ($noMean -gt 0) { [math]::Round(($noMean - $wiMean) / $noMean * 100, 1) } else { 0 }

    Write-Host "--- 亲和的效果 ---" -ForegroundColor Yellow
    Write-Host ("  前缀缓存命中率: {0:P1}  →  {1:P1}   （{2:+0.0;-0.0} 个百分点）" -f $noHit, $wiHit, $hitGain)
    Write-Host ("  平均 TTFT     : {0:N1}ms → {1:N1}ms  （{2:+0.0;-0.0}%）" -f $noMean, $wiMean, $meanGain)
}

$outPath = "$ArtifactsDir/p5_affinity_result.json"
@{
    generated_at = (Get-Date).ToString('o')
    rate         = $Rate
    prefix_pool  = $PrefixPool
    rounds       = $Rounds
    per_round    = $rows
    summary      = $summary
} | ConvertTo-Json -Depth 8 | Set-Content -Path $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan
