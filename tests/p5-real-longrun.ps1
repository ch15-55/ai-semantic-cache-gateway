# 真机长测：把真机对照从 25 秒扩到 5 分钟，以获得足够的 P99 样本。
#
# 为什么必须扩长（评审意见）：
#
#	原先每轮 25 秒、2.0 req/s，一轮只有约 49 个请求。P99 是对第 99 百分位的
#	估计，49 个样本下它实际只是"最大值"——统计上几乎没有意义，
#	两轮之间的差异也无法区分是真实效应还是抽样波动。
#
#	扩到 5 分钟后每轮约 600 个请求，P99 落在第 6 个尾部样本上，
#	才具备可比性。**报告里引用 P99 时，样本量必须一并给出**。
#
# 请求序列的固定性说明：
#   - 重复请求取自固定集合（dataset-size 10），整轮不变 —— 缓存这一考察对象才成立；
#   - 新请求必须每次唯一，否则它们也会命中缓存、人为抬高命中率。
#     因此"完全固定的请求序列"与"检验缓存未命中路径"在原理上不可兼得，
#     这里固定的是**重复集合**与**速率**，新请求保持唯一。

[CmdletBinding()]
param(
    [double]$Rate = 2.0,
    [string]$Duration = '5m',
    [string]$Warmup = '30s',
    [int]$Concurrency = 16,
    [int]$DatasetSize = 10,
    [int]$MaxTokens = 32,
    [int]$SystemPromptRepeats = 10,
    [int]$Rounds = 1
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
$Model = 'qwen2.5-1.5b-instruct'
$LoadGen = "$BinDir/loadgen.exe"

$h = @{ Authorization = "Bearer $Key" }
function Reset-Gw {
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST -Headers $h -TimeoutSec 10 | Out-Null
        Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST -Headers $h -TimeoutSec 10 | Out-Null
    } catch { }
}

Write-Host "`n########## 真机长测（每面 $Duration）##########" -ForegroundColor Cyan
Write-Host "速率=$Rate req/s  并发=$Concurrency  预热=$Warmup  重复集合=$DatasetSize"
Write-Host "预计每面请求数约 $([int]($Rate * 300)) 个（5 分钟）`n"

$rows = @()
for ($round = 1; $round -le $Rounds; $round++) {
    # 交替顺序，抵消时间漂移（GPU 温度、显存碎片）
    $order = if ($round % 2 -eq 1) {
        @(@('baseline', $BaselineURL), @('gateway', $GatewayURL))
    } else {
        @(@('gateway', $GatewayURL), @('baseline', $BaselineURL))
    }

    foreach ($it in $order) {
        $name = $it[0]; $url = $it[1]
        Reset-Gw
        Start-Sleep -Seconds 3
        $csv = "$ArtifactsDir/reallong_${name}_r$round.csv"
        Write-Host ("  运行 {0} ..." -f $name) -ForegroundColor DarkGray
        & $LoadGen -url $url -key $Key -model $Model -label "reallong_${name}_r$round" `
            -concurrency $Concurrency -duration $Duration -warmup $Warmup `
            -repeat-ratio 0.5 -dataset-size $DatasetSize -max-tokens $MaxTokens `
            -system-prompt-repeats $SystemPromptRepeats -tenant benchmark `
            -rps $Rate -csv $csv -quiet 2>&1 | Out-Null

        $j = Get-Content ($csv -replace '\.csv$', '_summary.json') -Raw | ConvertFrom-Json
        $cacheable = [int]$j.cache.hit + [int]$j.cache.merged + [int]$j.cache.miss
        $row = [pscustomobject]@{
            round   = $round
            face    = $name
            n       = [int]$j.total
            p50     = [math]::Round([double]$j.ttft_ms.p50, 1)
            p95     = [math]::Round([double]$j.ttft_ms.p95, 1)
            p99     = [math]::Round([double]$j.ttft_ms.p99, 1)
            tpot99  = [math]::Round([double]$j.tpot_ms.p99, 2)
            tpotMean = [math]::Round([double]$j.tpot_ms.mean, 2)
            qps     = [math]::Round([double]$j.qps, 2)
            rateOK  = $j.rate_ok
            hit     = [int]$j.cache.hit
            hitRate = if ($cacheable -gt 0) { [math]::Round(([int]$j.cache.hit + [int]$j.cache.merged) / $cacheable, 4) } else { 0 }
            failed  = [int]$j.failed
        }
        $rows += $row
        Write-Host ("  {0,-8} n={1,4}  P50={2,7:N1}  P95={3,7:N1}  P99={4,7:N1}  TPOT99={5,6:N2}  {6,5:N2} req/s  rate_ok={7,-5} 命中率={8,5:P1} 失败={9}" -f `
            $name, $row.n, $row.p50, $row.p95, $row.p99, $row.tpot99, $row.qps, $row.rateOK, $row.hitRate, $row.failed) `
            -ForegroundColor $(if ($name -eq 'gateway') { 'Green' } else { 'Gray' })
    }
}

Write-Host "`n########## 汇总 ##########" -ForegroundColor Cyan
$b = $rows | Where-Object { $_.face -eq 'baseline' }
$g = $rows | Where-Object { $_.face -eq 'gateway' }
$bp = ($b | Measure-Object -Property p99 -Average).Average
$gp = ($g | Measure-Object -Property p99 -Average).Average
$bt = ($b | Measure-Object -Property tpot99 -Average).Average
$gt = ($g | Measure-Object -Property tpot99 -Average).Average
$bq = ($b | Measure-Object -Property qps -Average).Average
$gq = ($g | Measure-Object -Property qps -Average).Average

Write-Host ("  样本量      : 基线 {0} 个 / 网关 {1} 个" -f (($b | Measure-Object -Property n -Sum).Sum, ($g | Measure-Object -Property n -Sum).Sum))
Write-Host ("  实测速率    : 基线 {0:N2} / 网关 {1:N2} req/s   （两面均 rate_ok={2}）" -f $bq, $gq, (-not ($rows | Where-Object { -not $_.rateOK })))
Write-Host ("  P99 TTFT    : {0:N1} → {1:N1} ms   降低 {2:N1}%" -f $bp, $gp, (($bp - $gp) / $bp * 100))
Write-Host ("  P99 TPOT    : {0:N2} → {1:N2} ms   变化 {2:N1}%" -f $bt, $gt, (($bt - $gt) / $bt * 100))

$outPath = "$ArtifactsDir/real_longrun_result.json"
@{
    generated_at = (Get-Date).ToString('o')
    rate         = $Rate
    duration     = $Duration
    rounds       = $Rounds
    model        = $Model
    per_run      = $rows
    summary      = @{
        baseline_p99   = $bp
        gateway_p99    = $gp
        p99_reduction  = ($bp - $gp) / $bp * 100
        baseline_tpot99 = $bt
        gateway_tpot99  = $gt
        tpot_change_pct = ($gt - $bt) / $bt * 100
        baseline_qps   = $bq
        gateway_qps    = $gq
    }
} | ConvertTo-Json -Depth 6 | Set-Content $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan
