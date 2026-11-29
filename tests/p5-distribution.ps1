# 调度分布对照：验证"派发份额门控"是否消除了长期倾斜。
#
# 为什么需要这个专门的脚本：
#
#   此前的对照压测只报 P99 与吞吐，两个指标都**看不出倾斜**——
#   实测中 80/20 的倾斜在 23 req/s 下只让 P99 从 452ms 变成 470ms，
#   落在噪声里。要验证倾斜是否被修好，必须直接测**后端请求分布**。
#
# 度量方式：读每个 mock 的 /metrics 里 mock:requests_completed_total，
# 取运行前后的差值。这是**后端亲口说的**收到了多少请求，
# 不受网关侧任何统计口径影响——用它做判据可以排除"网关自报"的偏差。
#
# 用法：
#   pwsh -File tests/p5-distribution.ps1                     # 默认 23 req/s × 5 轮
#   pwsh -File tests/p5-distribution.ps1 -Rate 14 -Rounds 3

[CmdletBinding()]
param(
    [double]$Rate = 23,
    [string]$Duration = '20s',
    [string]$Warmup = '5s',
    # 注意：这个变量名不能叫 $rounds —— PowerShell 变量名大小写不敏感，
    # $rounds 与 $Rounds 是同一个变量，会把 [int] 参数覆盖成数组并直接报错。
    [int]$Rounds = 5,
    [int]$DatasetSize = 100,
    [int]$MaxTokens = 48,
    [int]$SystemPromptRepeats = 30,
    # 采样 ?explain 的时间间隔（秒）。0 表示不采样。
    [double]$SampleEverySec = 2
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

# 倾斜的判定阈值。两个实例完全对称，理想分布是 50/50。
# 30% 的偏差（即 65/35）已经远超统计噪声，取它作为"明显倾斜"的门槛。
$SkewThreshold = 0.30

Write-Host "`n########## 调度分布对照：派发份额门控效果 ##########" -ForegroundColor Cyan
Write-Host "速率=$Rate req/s  单轮=$Duration  预热=$Warmup  轮数=$Rounds  采样间隔=${SampleEverySec}s"
Write-Host "判定：任一实例占比偏离 50% 超过 $([int]($SkewThreshold*100))% 即视为倾斜。`n"

function Get-MockCompleted {
    param([int]$Port)
    $raw = Invoke-WebRequest -Uri ("http://127.0.0.1:{0}/metrics" -f $Port) -TimeoutSec 10 -UseBasicParsing
    $m = [regex]::Match($raw.Content, 'mock:requests_completed_total\{[^}]*\}\s+(\d+)')
    if (-not $m.Success) { throw "无法从 :$Port 的 /metrics 读到 completed 计数" }
    return [int64]$m.Groups[1].Value
}

# 动态解析模型名，不写死。
#
# 这里踩过一个坑：脚本原先写死一个不存在的模型名，接口返回
# {"error":"没有可用的后端实例"}，采样列全是空值，
# 却被当成"门控从未触发"，得出了完全错误的结论。
# 模型名从 /debug/instances 里读，永远与实际配置一致。
function Get-ModelName {
    $d = Invoke-RestMethod -Uri "$GatewayURL/debug/instances" `
        -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10
    return $d.instances[0].model
}

# 解析 '30s' / '500ms' 这类时长字面量。
# [TimeSpan]::Parse 只认 '00:00:30'，传入 '30s' 会直接抛异常。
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

$ModelName = Get-ModelName
Write-Host "模型=$ModelName"

function Reset-All {
    foreach ($port in $MockPorts) {
        try { Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/up" -f $port) -Method POST -TimeoutSec 10 | Out-Null } catch { }
        try { Invoke-RestMethod -Uri ("http://127.0.0.1:{0}/admin/reset" -f $port) -Method POST -TimeoutSec 10 | Out-Null } catch { }
    }
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    } catch { }
    # 复位实例状态**并清空调度器的派发份额历史**。
    # 后者是本轮修复新增的：派发份额是跨请求累积的状态，
    # 若不清空，下一轮会继承上一轮的倾斜历史，轮次之间不再独立。
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    } catch { }
    Start-Sleep -Milliseconds 600
}

# 采样一次 ?explain，取回各实例的派发份额与两道门控系数。
# 用于回答"门控到底有没有在工作"，而不只是看最终分布。
function Sample-Explain {
    try {
        $e = Invoke-RestMethod -Uri "$GatewayURL/debug/instances?explain=$ModelName" `
            -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 5
        return $e.candidates | ForEach-Object {
            [pscustomobject]@{
                instance      = $_.instance
                share         = [double]$_.dispatch_share
                dispatch_gate = [double]$_.dispatch_gate
                instant_gate  = [double]$_.instant_gate
                gate          = [double]$_.affinity_gate
                inflight      = [int]$_.reserved
            }
        }
    } catch {
        return $null
    }
}

$rows = @()
for ($round = 1; $round -le $Rounds; $round++) {
    Write-Host "===== 第 $round / $Rounds 轮 =====" -ForegroundColor Yellow

    Reset-All
    Start-Sleep -Seconds 1

    $before = @{}
    foreach ($port in $MockPorts) { $before[$port] = Get-MockCompleted -Port $port }

    $csv = "$ArtifactsDir/p5d_r{0}.csv" -f $round
    $samples = @()

    # 在压测进行中并行采样派发份额，捕捉门控的工作状态。
    $job = $null
    if ($SampleEverySec -gt 0) {
        $job = Start-Job -ScriptBlock {
            param($url, $key, $every, $seconds, $model)
            $out = @()
            $elapsed = 0.0
            while ($elapsed -lt $seconds) {
                Start-Sleep -Milliseconds ([int]($every * 1000))
                $elapsed += $every
                try {
                    $e = Invoke-RestMethod -Uri "$url/debug/instances?explain=$model" `
                        -Headers @{ Authorization = "Bearer $key" } -TimeoutSec 5
                    foreach ($c in $e.candidates) {
                        $out += [pscustomobject]@{
                            t             = [math]::Round($elapsed, 1)
                            instance      = $c.instance
                            share         = [double]$c.dispatch_share
                            dispatch_gate = [double]$c.dispatch_gate
                        }
                    }
                } catch { }
            }
            return $out
        } -ArgumentList $GatewayURL, $Key, $SampleEverySec, `
            ((ConvertTo-Seconds $Duration) + (ConvertTo-Seconds $Warmup)), $ModelName
    }

    $genArgs = @(
        '-url', $GatewayURL, '-key', $Key, '-label', "dist_r$round",
        '-concurrency', '16', '-duration', $Duration, '-warmup', $Warmup,
        '-repeat-ratio', '0.5', '-dataset-size', $DatasetSize,
        '-max-tokens', $MaxTokens, '-system-prompt-repeats', $SystemPromptRepeats,
        '-tenant', $Tenant, '-rps', "$Rate", '-csv', $csv, '-quiet'
    )
    & $LoadGen @genArgs 2>&1 | Out-Null

    if ($job) {
        $samples = Receive-Job -Job $job -Wait -AutoRemoveJob
    }

    $after = @{}
    foreach ($port in $MockPorts) { $after[$port] = Get-MockCompleted -Port $port }

    $d1 = $after[9001] - $before[9001]
    $d2 = $after[9002] - $before[9002]
    $total = $d1 + $d2
    $share1 = if ($total -gt 0) { $d1 / $total } else { 0 }
    $share2 = if ($total -gt 0) { $d2 / $total } else { 0 }
    $skew = if ($total -gt 0) { [math]::Abs($share1 - 0.5) * 2 } else { 0 }

    $json = $csv -replace '\.csv$', '_summary.json'
    $sum = Get-Content $json -Raw | ConvertFrom-Json

    # 门控在整轮中的最严格取值，说明它是否真的触发过。
    $maxShareHot = 0.0
    $minDispatchGate = 1.0
    if ($samples) {
        $maxShareHot = ($samples | Measure-Object -Property share -Maximum).Maximum
        $minDispatchGate = ($samples | Measure-Object -Property dispatch_gate -Minimum).Minimum
    }

    $row = [pscustomobject]@{
        round        = $round
        mock_a       = [int]$d1
        mock_b       = [int]$d2
        share_a      = [math]::Round($share1, 4)
        skew         = [math]::Round($skew, 4)
        max_share    = [math]::Round($maxShareHot, 4)
        min_disp_gate = [math]::Round($minDispatchGate, 4)
        p99          = [math]::Round([double]$sum.ttft_ms.p99, 1)
        p50          = [math]::Round([double]$sum.ttft_ms.p50, 1)
        qps          = [math]::Round([double]$sum.qps, 2)
        failed       = [int]$sum.failed
        hit          = [int]$sum.cache.hit
        miss         = [int]$sum.cache.miss
    }
    $rows += $row

    $flag = if ($skew -gt $SkewThreshold) { 'SKEW!' } else { 'ok' }
    $color = if ($skew -gt $SkewThreshold) { 'Red' } else { 'Green' }
    Write-Host ("  A={0,4} ({1,5:P1})  B={2,4} ({3,5:P1})  倾斜={4,5:P1}  P99={5,7:N1}ms  {6,6:N2} req/s  失败={7}  [{8}]" -f `
        $d1, $share1, $d2, $share2, $skew, $sum.ttft_ms.p99, $sum.qps, $sum.failed, $flag) -ForegroundColor $color
}

Write-Host "`n########## 汇总 ##########" -ForegroundColor Cyan
$rows | Format-Table round, mock_a, mock_b, share_a, skew, max_share, min_disp_gate, p99, qps, failed -AutoSize

$skews = $rows | ForEach-Object { $_.skew }
$p99s = $rows | ForEach-Object { $_.p99 }
$qpsv = $rows | ForEach-Object { $_.qps }

$skewMean = ($skews | Measure-Object -Average).Average
$skewMax = ($skews | Measure-Object -Maximum).Maximum
$p99Mean = ($p99s | Measure-Object -Average).Average
$qpsMean = ($qpsv | Measure-Object -Average).Average

Write-Host ("  平均倾斜      = {0,6:P1}" -f $skewMean)
Write-Host ("  最大倾斜      = {0,6:P1}" -f $skewMax) -ForegroundColor $(if ($skewMax -gt $SkewThreshold) { 'Red' } else { 'Green' })
Write-Host ("  P99 TTFT 均值 = {0,7:N1} ms" -f $p99Mean)
Write-Host ("  吞吐均值      = {0,7:N2} req/s" -f $qpsMean)
Write-Host ("  失败总数      = {0}" -f (($rows | Measure-Object -Property failed -Sum).Sum))

$skewed = ($rows | Where-Object { $_.skew -gt $SkewThreshold }).Count
$verdict = if ($skewed -eq 0) {
    "PASS：$Rounds 轮全部落在 ±$([int]($SkewThreshold*100))% 以内，长期倾斜已消除"
} else {
    "FAIL：$Rounds 轮中有 $skewed 轮倾斜超过 $([int]($SkewThreshold*100))%"
}
Write-Host "`n  $verdict" -ForegroundColor $(if ($skewed -eq 0) { 'Green' } else { 'Red' })

$outPath = "$ArtifactsDir/p5_distribution_result.json"
@{
    generated_at = (Get-Date).ToString('o')
    rate         = $Rate
    duration     = $Duration
    rounds       = $Rounds
    skew_threshold = $SkewThreshold
    per_round    = $rows
    summary      = @{
        skew_mean   = $skewMean
        skew_max    = $skewMax
        p99_mean    = $p99Mean
        qps_mean    = $qpsMean
        skewed_rounds = $skewed
        verdict     = $verdict
    }
} | ConvertTo-Json -Depth 8 | Set-Content -Path $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan

if ($skewed -eq 0) { exit 0 } else { exit 1 }



