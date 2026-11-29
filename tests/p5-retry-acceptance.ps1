# 跨节点重试验收：注入 10% 的 503，比较"有重试"与"无重试基线"的成功率
#
# 验收标准（来自评审的 P0-4 条目）：
#   1. 随机让一个后端产生 10% 的 503；
#   2. 网关的成功率**明显高于**无重试基线；
#   3. 重试比例不超过预算（默认 5%）。
#
# 方法：
#   - 两个 Mock 后端，只给其中一个注入 10% 的 503（errorStatus=503）；
#   - 基线 = 直连两个后端的朴素轮询（无重试），同负载跑一遍；
#   - 网关 = 动态调度 + 跨节点重试，同负载跑一遍；
#   - 两面用同一份固定轨迹，保证请求集合与顺序完全一致；
#   - 成功率 = 成功请求数 / 总请求数；重试比例从网关的 /metrics 读取。
#
# 为什么必须用固定轨迹：基线与网关的请求集合若不同，成功率差异里会混进
# 输入差异。这与 P5 严格复测里踩过的坑是同一个（见 README 的真机数据说明）。
#
# 用法：
#   pwsh -File tests/p5-retry-acceptance.ps1
#   pwsh -File tests/p5-retry-acceptance.ps1 -ErrorRate 0.1 -Rate 20 -Duration 60s

[CmdletBinding()]
param(
    [double]$ErrorRate = 0.1,
    [double]$Rate = 20,
    [string]$Duration = '60s',
    [string]$Warmup = '8s',
    [int]$Concurrency = 64,
    # 0 表示不启用重试，用于造"无重试"对照（需要改配置重启网关）
    [switch]$NoRetryComparison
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
$MockA = 'http://127.0.0.1:9001'
$MockB = 'http://127.0.0.1:9002'
$Key = 'sk-dev-local-only'
$Model = 'qwen2.5-14b-instruct'
$LoadGen = "$BinDir/loadgen.exe"
$Dir = "$ArtifactsDir/retry"
New-Item -ItemType Directory -Force -Path $Dir | Out-Null
$H = @{ Authorization = "Bearer $Key" }

function Say([string]$m, [string]$c = 'Gray') { Write-Host $m -ForegroundColor $c }

function Set-MockConfig {
    param([string]$Url, [hashtable]$Params)
    $qs = ($Params.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join '&'
    try { Invoke-RestMethod -Uri "$Url/admin/config?$qs" -Method POST -TimeoutSec 10 | Out-Null } catch {
        throw "配置后端失败 $Url : $($_.Exception.Message)"
    }
}

function Reset-All {
    foreach ($u in $MockA, $MockB) {
        try { Invoke-RestMethod -Uri "$u/admin/reset" -Method POST -TimeoutSec 10 | Out-Null } catch { }
    }
    try { Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST -Headers $H -TimeoutSec 15 | Out-Null } catch { }
    try { Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST -Headers $H -TimeoutSec 15 | Out-Null } catch { }
}

# 读取网关的重试计数（routecache_retries_total{result=...}）
function Get-RetryStats {
    try {
        $txt = (Invoke-WebRequest "$GatewayURL/metrics" -Headers $H -TimeoutSec 10).Content
    } catch { return $null }
    $out = @{}
    foreach ($line in ($txt -split "`n")) {
        if ($line -match '^routecache_retries_total\{[^}]*result="([^"]+)"[^}]*\}\s+([0-9.eE+]+)') {
            $out[$Matches[1]] = [double]$Matches[2]
        }
    }
    return $out
}

Say "`n########## 跨节点重试验收（注入 $([int]($ErrorRate*100))% 的 503）##########" 'Cyan'

# ---- 1. 注入故障：只让 mock-a 概率性返回 503 ----
Set-MockConfig -Url $MockA -Params @{ errorRate = $ErrorRate; errorStatus = 503 }
Set-MockConfig -Url $MockB -Params @{ errorRate = 0; errorStatus = 503 }
$cfgA = Invoke-RestMethod -Uri "$MockA/admin/config" -TimeoutSec 10
Say ("mock-a: error_rate={0}  error_status={1}" -f $cfgA.error_rate, $cfgA.error_status) 'Yellow'
Say "mock-b: error_rate=0（健康）" 'Yellow'

# ---- 2. 生成固定轨迹（两面共用）----
$trace = Join-Path $Dir 'trace_retry.jsonl'
if (Test-Path $trace) { Remove-Item $trace -Force }
& $LoadGen -trace-out $trace -rps $Rate -duration $Duration -warmup $Warmup `
    -repeat-ratio 0.5 -dataset-size 10 -max-tokens 16 -system-prompt-repeats 5 `
    -prefix-pool 1 2>&1 | Out-Null
if ($LASTEXITCODE -ne 0) { throw "轨迹生成失败" }
Say "轨迹: $trace  sha256=$((Get-FileHash $trace).Hash.Substring(0,16))…"

# 重试计数是 Prometheus 累加量，**从网关进程启动起累积**，不会因为本脚本跑完而清零。
# 因此必须取"本次运行前后的差值"，否则分母只算本轮请求、分子却含历史，
# 比例会被系统性高估（实测：真实 1.7% 被算成 5.9%，直接误报超预算）。
$retryBefore = Get-RetryStats
if ($null -eq $retryBefore) { $retryBefore = @{} }

function Invoke-Face {
    param([string]$Face, [string]$Tag, [double]$Rate)
    $url = if ($Face -eq 'gateway') { $GatewayURL } else { $BaselineURL }
    $csv = Join-Path $Dir "$Tag.csv"
    Reset-All
    Start-Sleep -Seconds 2
    & $LoadGen -trace $trace -url $url -key $Key -model $Model -concurrency $Concurrency `
        -rps $Rate -label $Tag -csv $csv -quiet *>&1 | Out-Null
    $j = Get-Content ($csv -replace '\.csv$', '_summary.json') -Raw | ConvertFrom-Json
    return @{ Json = $j; Csv = $csv }
}

# ---- 3. 交替跑两面，抵消时间漂移 ----
$results = @{}
# 重试计数是 Prometheus 累加量，不会被 /debug/instances 的重置清零，
# 因此分母必须用**两轮网关请求数之和**，否则比例会被高估（甚至翻倍）。
$gwTotalAllRounds = 0
foreach ($round in 1, 2) {
    $order = if ($round % 2 -eq 1) { @('gateway', 'baseline') } else { @('baseline', 'gateway') }
    foreach ($face in $order) {
        $tag = "retry_r${round}_$face"
        $r = Invoke-Face -Face $face -Tag $tag -Rate $Rate
        $j = $r.Json
        # 延迟统计只算成功请求；失败请求（503）的耗时没有意义。
        $results[$face] = $j
        if ($face -eq 'gateway') { $gwTotalAllRounds += [int]$j.total }
        Say ("  r{0} {1,-8} 总={2,-5} 成功={3,-5} 失败={4,-5} 成功率={5,6:N2}%  P99={6,8:N1}ms" -f `
                $round, $face, $j.total, $j.success, $j.failed,
            (100.0 * $j.success / [math]::Max(1, $j.total)), $j.ttft_ms.p99) `
            -ForegroundColor $(if ($face -eq 'gateway') { 'Green' } else { 'Gray' })
    }
}

# ---- 4. 汇总 ----
$retries = Get-RetryStats
function Get-RetryDelta {
    param([string]$Key)
    $before = if ($retryBefore -and $retryBefore.ContainsKey($Key)) { [double]$retryBefore[$Key] } else { 0 }
    $after = if ($retries -and $retries.ContainsKey($Key)) { [double]$retries[$Key] } else { 0 }
    return [int]($after - $before)
}
$gwSuccess = 100.0 * $results['gateway'].success / [math]::Max(1, $results['gateway'].total)
$blSuccess = 100.0 * $results['baseline'].success / [math]::Max(1, $results['baseline'].total)

$retryAttempted = Get-RetryDelta -Key 'attempted'
$retryRecovered = Get-RetryDelta -Key 'recovered'
$retryRatio = if ($gwTotalAllRounds -gt 0) { 100.0 * $retryAttempted / $gwTotalAllRounds } else { 0 }

Say "`n########## 结果 ##########" 'Cyan'
Say ("  注入故障      : mock-a 有 {0:N0}% 的请求返回 503" -f ($ErrorRate * 100))
Say ("  无重试基线成功率: {0:N2}%" -f $blSuccess)
Say ("  网关成功率      : {0:N2}%   （提升 {1:N2} 个百分点）" -f $gwSuccess, ($gwSuccess - $blSuccess))
Say ("  重试次数        : {0}（其中救回 {1}）  占请求量 {2:N2}%（预算上限 5%，分母 {3} 个网关请求）" -f `
        $retryAttempted, $retryRecovered, $retryRatio, $gwTotalAllRounds)

$verdict = @()
if ($gwSuccess -gt $blSuccess + 1.0) {
    $verdict += "✓ 网关成功率明显高于无重试基线"
} else {
    $verdict += "✗ 未观察到成功率提升（检查 503 注入是否生效、重试是否被预算拦住）"
}
if ($retryRatio -le 5.0) {
    $verdict += "✓ 重试比例在 5% 预算内"
} else {
    $verdict += "✗ 重试比例超过 5% 预算"
}
foreach ($v in $verdict) { Say "  $v" $(if ($v.StartsWith('✓')) { 'Green' } else { 'Red' }) }

$outPath = Join-Path $Dir 'retry_acceptance_result.json'
@{
    generated_at   = (Get-Date).ToString('o')
    error_rate     = $ErrorRate
    rate           = $Rate
    duration       = $Duration
    gateway        = @{ total = $results['gateway'].total; success = $results['gateway'].success; failed = $results['gateway'].failed; success_pct = $gwSuccess }
    baseline       = @{ total = $results['baseline'].total; success = $results['baseline'].success; failed = $results['baseline'].failed; success_pct = $blSuccess }
    retries        = @{ attempted = $retryAttempted; recovered = $retryRecovered; ratio_pct = $retryRatio }
    trace_sha256   = (Get-FileHash $trace).Hash
} | ConvertTo-Json -Depth 6 | Set-Content $outPath -Encoding UTF8
Say "`n结果已写入: $outPath" 'Cyan'

# 收尾：清掉注入，避免影响后续测试
Set-MockConfig -Url $MockA -Params @{ errorRate = 0 }
Say "已清除 mock-a 的故障注入" 'DarkGray'
