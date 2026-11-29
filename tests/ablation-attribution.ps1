# 归因消融：把"网关总体收益"拆成"缓存"与"调度"两部分。
#
# 为什么必须做归因：
#
#   对照实验只能回答"网关比直连好多少"，不能回答"好在哪"。
#   如果报告只写"P99 降低 43%"，评审无法判断这是缓存带来的、
#   还是调度/亲和带来的，也无法判断某个组件失效时会损失多少。
#
#   做法是把网关跑三种配置（每次只改一个开关，其余逐字相同）：
#
#     full     缓存开、亲和开   → 完整能力
#     nocache  缓存关、亲和开   → 只有调度与亲和
#     noaff    缓存开、亲和关   → 只有缓存与调度
#
#   三者的差值就是把收益归因到各组件。每一面同时报告 TTFT 与 TPOT：
#   亲和可能减少 prefill，却因热点收敛恶化 decode；只看 TTFT 会漏掉
#   与决赛 TPOT 指标相反的副作用。前缀池必须大于 1，否则所有实例都能
#   预热同一个前缀，亲和 ON/OFF 没有可归因的差异。
#
# 用法：
#   pwsh -File tests/ablation-attribution.ps1 -Rate 50 -Rounds 2

[CmdletBinding()]
param(
    [double]$Rate = 50,
    [string]$Duration = '30s',
    [string]$Warmup = '5s',
    [int]$Rounds = 2,
    [int]$Concurrency = 128,
    [int]$DatasetSize = 100,
    [int]$MaxTokens = 48,
    [int]$SystemPromptRepeats = 30,
    [int]$PrefixPool = 4,
    # 只跑指定配置（逗号分隔），便于分批执行。默认全跑。
    [string[]]$Only = @()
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
$MockPorts = @(9001, 9002)

# 三种被测配置。每一项都是"配置文件名 + 说明 + 预期"，
# 说明写在这里是为了让脚本自带解释力，不必回去翻文档。
$Profiles = @(
    [pscustomobject]@{ Name = 'full';    Config = "$ConfigDir/config.dev.yaml";       Desc = '缓存开 + 亲和开（完整能力）' }
    [pscustomobject]@{ Name = 'nocache'; Config = "$ConfigDir/config.nocache.yaml";   Desc = '缓存关 + 亲和开（只有调度/亲和）' }
    [pscustomobject]@{ Name = 'noaff';   Config = "$ConfigDir/config.noaffinity.yaml"; Desc = '缓存开 + 亲和关（只有缓存/调度）' }
)

if ($Only.Count -gt 0) {
    $Profiles = $Profiles | Where-Object { $Only -contains $_.Name }
}

Write-Host "`n########## 归因消融 ##########" -ForegroundColor Cyan
if ($PrefixPool -lt 2) { throw "归因消融的 PrefixPool 必须 >= 2；单前缀无法验证亲和收益。" }
Write-Host "速率=$Rate req/s  单轮=$Duration  轮数=$Rounds  并发=$Concurrency（worker 数） 前缀池=$PrefixPool"
Write-Host "注：并发数必须远大于 速率×单请求耗时，否则开环速率会被 worker 数截断。`n"

function Restart-Gateway {
    param([string]$ConfigPath)
    $gw = Get-Process -Name gateway -ErrorAction SilentlyContinue
    if ($gw) { Stop-Process -Id $gw.Id -Force; Start-Sleep -Milliseconds 900 }
    Start-Process -FilePath (Join-Path $BinDir 'gateway.exe') `
        -ArgumentList '-config', ('"{0}"' -f $ConfigPath) `
        -WorkingDirectory $RepoRoot -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $ArtifactsDir 'gw_ablate_out.log') `
        -RedirectStandardError (Join-Path $ArtifactsDir 'gw_ablate_dbg.log')
    # 等健康检查通过，最多 10 秒。
    for ($i = 0; $i -lt 20; $i++) {
        Start-Sleep -Milliseconds 500
        try {
            $h = Invoke-RestMethod -Uri "$GatewayURL/healthz" -TimeoutSec 3
            if ($h.status -eq 'ok') { return $true }
        } catch { }
    }
    return $false
}

function Reset-All {
    foreach ($port in $MockPorts) {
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
foreach ($p in $Profiles) {
    Write-Host "===== 配置 $($p.Name)：$($p.Desc) =====" -ForegroundColor Yellow
    if (-not (Test-Path $p.Config)) {
        Write-Host "  缺少配置文件 $($p.Config)，跳过" -ForegroundColor Red
        continue
    }
    if (-not (Restart-Gateway -ConfigPath $p.Config)) {
        Write-Host "  网关启动失败，跳过" -ForegroundColor Red
        continue
    }
    Write-Host "  网关已按新配置重启" -ForegroundColor DarkGray

    for ($round = 1; $round -le $Rounds; $round++) {
        Reset-All
        Start-Sleep -Seconds 2
        $csv = "$ArtifactsDir/ablate_$($p.Name)_r$round.csv"
        & $LoadGen -url $GatewayURL -key $Key -label "ablate_$($p.Name)_r$round" `
            -concurrency $Concurrency -duration $Duration -warmup $Warmup `
            -repeat-ratio 0.5 -dataset-size $DatasetSize -max-tokens $MaxTokens `
            -system-prompt-repeats $SystemPromptRepeats -prefix-pool $PrefixPool -tenant $Tenant `
            -rps $Rate -csv $csv -quiet 2>&1 | Out-Null
        $j = Get-Content ($csv -replace '\.csv$', '_summary.json') -Raw | ConvertFrom-Json
        $cacheable = [int]$j.cache.hit + [int]$j.cache.merged + [int]$j.cache.miss
        # HIT 是精确响应缓存回放；MERGED 是同键并发合并，两者不得在报告中混称为“命中”。
        $exactHitRate = if ($cacheable -gt 0) { [int]$j.cache.hit / $cacheable } else { 0 }
        $mergedRate = if ($cacheable -gt 0) { [int]$j.cache.merged / $cacheable } else { 0 }
        $backendAvoidanceRate = $exactHitRate + $mergedRate
        $row = [pscustomobject]@{
            profile = $p.Name
            round   = $round
            ttft_p50 = [math]::Round([double]$j.ttft_ms.p50, 1)
            ttft_p99 = [math]::Round([double]$j.ttft_ms.p99, 1)
            ttft_mean = [math]::Round([double]$j.ttft_ms.mean, 1)
            tpot_p50 = [math]::Round([double]$j.tpot_ms.p50, 2)
            tpot_p99 = [math]::Round([double]$j.tpot_ms.p99, 2)
            tpot_mean = [math]::Round([double]$j.tpot_ms.mean, 2)
            qps     = [math]::Round([double]$j.qps, 2)
            rate_ok = $j.rate_ok
            exact_hit_rate = [math]::Round($exactHitRate, 4)
            merged_rate = [math]::Round($mergedRate, 4)
            backend_avoidance_rate = [math]::Round($backendAvoidanceRate, 4)
            failed  = [int]$j.failed
        }
        $rows += $row
        Write-Host ("  r{0}: TTFT P99={1,7:N1}ms  TPOT P99={2,6:N2}ms  {3,6:N2} req/s  精确命中={4,5:P1}  合并={5,5:P1}  免推理={6,5:P1}  失败={7}  rate_ok={8}" -f `
            $round, $row.ttft_p99, $row.tpot_p99, $row.qps, $row.exact_hit_rate, $row.merged_rate, $row.backend_avoidance_rate, $row.failed, $row.rate_ok)
    }
}

Write-Host "`n########## 汇总（各配置多轮均值）##########" -ForegroundColor Cyan
$summary = $rows | Group-Object profile | ForEach-Object {
    $g = $_.Group
    [pscustomobject]@{
        profile = $_.Name
        rounds  = $g.Count
        ttft_p50 = [math]::Round(($g | Measure-Object -Property ttft_p50 -Average).Average, 1)
        ttft_p99 = [math]::Round(($g | Measure-Object -Property ttft_p99 -Average).Average, 1)
        ttft_mean = [math]::Round(($g | Measure-Object -Property ttft_mean -Average).Average, 1)
        tpot_p50 = [math]::Round(($g | Measure-Object -Property tpot_p50 -Average).Average, 2)
        tpot_p99 = [math]::Round(($g | Measure-Object -Property tpot_p99 -Average).Average, 2)
        tpot_mean = [math]::Round(($g | Measure-Object -Property tpot_mean -Average).Average, 2)
        qps     = [math]::Round(($g | Measure-Object -Property qps -Average).Average, 2)
        exact_hit_rate = [math]::Round(($g | Measure-Object -Property exact_hit_rate -Average).Average, 4)
        merged_rate = [math]::Round(($g | Measure-Object -Property merged_rate -Average).Average, 4)
        backend_avoidance_rate = [math]::Round(($g | Measure-Object -Property backend_avoidance_rate -Average).Average, 4)
        failed  = ($g | Measure-Object -Property failed -Sum).Sum
    }
}
$summary | Format-Table -AutoSize

# 归因：以 full 为基准，看关掉每个组件会损失多少。
$full = $summary | Where-Object { $_.profile -eq 'full' }
if ($full) {
    Write-Host "--- 归因（相对完整配置的 P99 变化；正值表示完整配置更低）---" -ForegroundColor Yellow
    foreach ($s in $summary) {
        if ($s.profile -eq 'full') { continue }
        $ttftDelta = ($s.ttft_p99 - $full.ttft_p99) / $full.ttft_p99 * 100
        $tpotDelta = ($s.tpot_p99 - $full.tpot_p99) / $full.tpot_p99 * 100
        # 格式串里不能用 {2,+6:N1}：.NET 的自定义数字格式不认这种写法，
        # 会抛 "Input string was not in a correct format"。
        # 正负号用 "+0.0;-0.0" 这类分段格式表达。
        Write-Host ("  关闭后 {0,-8}：TTFT P99 {1,7:N1}ms（{2:+0.0;-0.0}%） TPOT P99 {3,6:N2}ms（{4:+0.0;-0.0}%）" -f `
            $s.profile, $s.ttft_p99, $ttftDelta, $s.tpot_p99, $tpotDelta)
    }
}

$outPath = "$ArtifactsDir/ablation_attribution.json"
@{
    generated_at = (Get-Date).ToString('o')
    rate         = $Rate
    duration     = $Duration
    rounds       = $Rounds
    concurrency  = $Concurrency
    prefix_pool  = $PrefixPool
    cache_terms  = @{ exact_response_hit = 'HIT / (HIT + MERGED + MISS)'; singleflight_merged = 'MERGED / (HIT + MERGED + MISS)'; backend_avoidance = '(HIT + MERGED) / (HIT + MERGED + MISS)' }
    per_round    = $rows
    summary      = $summary
} | ConvertTo-Json -Depth 8 | Set-Content -Path $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan
