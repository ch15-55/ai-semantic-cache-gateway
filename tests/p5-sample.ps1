# 逐秒采样调度成本分项，用于定位"进入坏状态的那一瞬间"。
#
# 背景：P5 高负载（14 req/s）下的结果呈双峰——同一配置有时 P99 708ms
# （分布 50/50），有时 1284ms（分布 75/25）。只看最终分布无法定位原因，
# 必须看到状态翻转那一刻各实例的成本分项。
#
# 用法：
#   pwsh -File tests/p5-sample.ps1 -Rate 14 -Duration 30s
# 输出（写入产物目录，默认 artifacts/，可用
# MAAS_GATEWAY_ARTIFACTS_ROOT 指向仓库外的绝对路径）：
#   <artifacts-root>/p5_sample_<label>.csv   逐采样点的成本分项
#   <artifacts-root>/p5_sample_<label>.log   人类可读的时间线

[CmdletBinding()]
param(
    [double]$Rate = 14,
    [string]$Duration = '30s',
    [string]$Warmup = '6s',
    [int]$IntervalMS = 250,
    [string]$Label = 'sample',
    [string]$Model = 'qwen2.5-14b-instruct'
)

$ErrorActionPreference = 'Stop'

# --- 跨设备路径规则（对应 docs/governance/path-and-naming-standard.md）---
# 根目录只从绝对路径来源获得：MAAS_GATEWAY_PROJECT_ROOT（绝对路径），或脚本自身位置。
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

$Gateway = 'http://127.0.0.1:8080'
$Key = 'sk-dev-local-only'
$MockPorts = @(9001, 9002)

function AuthHeader { @{ Authorization = "Bearer $Key" } }

Write-Host "`n===== 调度状态逐秒采样 =====" -ForegroundColor Cyan
Write-Host "速率=$Rate req/s  时长=$Duration  采样间隔=${IntervalMS}ms"

# 把 Go 风格的时长（"24s" / "1m30s"）解析成秒数。
# Go 的 time.ParseDuration 支持这种写法，PowerShell 的 TimeSpan 不支持，
# 因此手工解析：提取所有 <数字><单位> 组合并累加。
function ConvertTo-Seconds([string]$d) {
    $total = 0.0
    foreach ($m in [regex]::Matches($d, '(\d+(?:\.\d+)?)(ms|s|m|h)')) {
        $v = [double]$m.Groups[1].Value
        switch ($m.Groups[2].Value) {
            'ms' { $total += $v / 1000 }
            's' { $total += $v }
            'm' { $total += $v * 60 }
            'h' { $total += $v * 3600 }
        }
    }
    if ($total -le 0) { throw "无法解析时长: $d" }
    return $total
}
$durationSec = ConvertTo-Seconds $Duration

# --- 复位 ---
foreach ($p in $MockPorts) {
    try { Invoke-RestMethod -Uri "http://127.0.0.1:$p/admin/reset" -Method POST -TimeoutSec 5 | Out-Null } catch { }
}
foreach ($u in 'cache', 'instances') {
    try {
        Invoke-RestMethod -Uri "$Gateway/debug/$u`?action=reset" -Method POST `
            -Headers (AuthHeader) -TimeoutSec 5 | Out-Null
    } catch { }
}
Start-Sleep -Seconds 3

$logs = $ArtifactsDir
$csvPath = Join-Path $logs "p5_sample_$Label.csv"
$logPath = Join-Path $logs "p5_sample_$Label.log"

# --- 后台启动压测 ---
# Start-Job 是独立进程，路径必须以绝对路径显式传入，不能依赖父进程的当前目录。
$loadJob = Start-Job -ScriptBlock {
    param($root, $binDir, $artifactsDir, $rate, $duration, $warmup, $label)
    Set-Location $root
    & (Join-Path $binDir 'loadgen.exe') -url http://127.0.0.1:8080 -key sk-dev-local-only `
        -label $label -concurrency 16 -rps $rate -duration $duration -warmup $warmup `
        -dataset-size 100 -max-tokens 48 -system-prompt-repeats 30 -tenant benchmark `
        -csv (Join-Path $artifactsDir "p5_$label.csv") -quiet 2>&1 | Out-Null
} -ArgumentList $RepoRoot, $BinDir, $ArtifactsDir, $Rate, $Duration, $Warmup, $Label

# --- 采样循环 ---
$start = Get-Date
$rows = @()
$timeline = @()
$prevCosts = @{}
$flips = 0

Write-Host "`n时间    A成本    B成本    差      A预留 B预留  A/TTFT  A陈旧  A亲和门控  A错误率  说明" -ForegroundColor Yellow

while ($true) {
    $elapsed = ((Get-Date) - $start).TotalSeconds
    if ($elapsed -gt ($durationSec + 12)) { break }

    try {
        $e = Invoke-RestMethod -Uri "$Gateway/debug/instances?explain=$Model" `
            -Headers (AuthHeader) -TimeoutSec 5
    } catch {
        Start-Sleep -Milliseconds $IntervalMS
        continue
    }

    $cands = @($e.candidates)
    if ($cands.Count -lt 2) { Start-Sleep -Milliseconds $IntervalMS; continue }

    $a = $cands[0]; $b = $cands[1]
    $costDiff = [Math]::Abs($a.cost - $b.cost)

    # 记录"领先者"的翻转：这是倾斜形成的信号
    $leader = if ($a.cost -le $b.cost) { $a.instance } else { $b.instance }
    $note = ''
    if ($prevCosts.ContainsKey('leader') -and $prevCosts['leader'] -ne $leader) {
        $flips++
        $note = "领先者切换 -> $leader"
    }
    $prevCosts['leader'] = $leader

    $rows += [pscustomobject]@{
        t_sec        = [math]::Round($elapsed, 2)
        cluster_med  = $e.cluster_median_ms
        cluster_infl = $e.cluster_inflight
        healthy      = $e.healthy
        a_cost       = $a.cost
        b_cost       = $b.cost
        cost_diff    = $costDiff
        a_reserved   = $a.reserved
        b_reserved   = $b.reserved
        a_ttft       = $a.ttft_used_ms
        b_ttft       = $b.ttft_used_ms
        a_stale      = $a.ttft_stale
        b_stale      = $b.ttft_stale
        a_gate       = $a.affinity_gate
        b_gate       = $b.affinity_gate
        a_expl       = $a.exploration_bonus
        b_expl       = $b.exploration_bonus
        leader       = $leader
    }

    $line = "  {0,5:N1}s  {1,7:N5} {2,7:N5} {3,7:N5}  {4,5} {5,5}  {6,6:N0} {7,-5}  {8,8:N2}  {9,7:N2}  {10}" -f `
        $elapsed, $a.cost, $b.cost, $costDiff, $a.reserved, $b.reserved, `
        $a.ttft_used_ms, $a.ttft_stale, $a.affinity_gate, $a.exploration_bonus, $note
    $timeline += $line
    Write-Host $line

    Start-Sleep -Milliseconds $IntervalMS
}

Wait-Job $loadJob | Out-Null
$loadOut = Receive-Job $loadJob
Remove-Job $loadJob -Force

$rows | Export-Csv -Path $csvPath -NoTypeInformation -Encoding UTF8
$timeline | Set-Content -Path $logPath -Encoding UTF8

# --- 汇总 ---
Write-Host "`n===== 采样汇总 =====" -ForegroundColor Cyan
Write-Host ("  采样点数: {0}   领先者切换次数: {1}" -f $rows.Count, $flips)

if ($rows.Count -gt 0) {
    $aLead = ($rows | Where-Object { $_.leader -like 'mock-a*' }).Count
    Write-Host ("  mock-a 领先的采样点占比: {0:P0}" -f ($aLead / $rows.Count))

    $bigGap = $rows | Where-Object { $_.cost_diff -gt 0.01 }
    Write-Host ("  成本差 > 0.01 的采样点: {0} / {1}" -f $bigGap.Count, $rows.Count)
    if ($bigGap.Count -gt 0) {
        Write-Host "  最大成本差出现在（前 5 个）：" -ForegroundColor Yellow
        $bigGap | Sort-Object cost_diff -Descending | Select-Object -First 5 | ForEach-Object {
            Write-Host ("    t={0,5:N1}s  差={1:N5}  A(cost={2:N5},ttft={3:N0},gate={4:N2})  B(cost={5:N5},ttft={6:N0},gate={7:N2})" -f `
                $_.t_sec, $_.cost_diff, $_.a_cost, $_.a_ttft, $_.a_gate, $_.b_cost, $_.b_ttft, $_.b_gate)
        }
    }

    # 检查预留是否泄漏
    $maxRes = ($rows | Measure-Object -Property a_reserved, b_reserved -Maximum)
    Write-Host ("  预留峰值: a={0}  b={1}" -f `
        ($rows | Measure-Object -Property a_reserved -Maximum).Maximum, `
        ($rows | Measure-Object -Property b_reserved -Maximum).Maximum)
}

Write-Host "`n逐采样数据: $csvPath" -ForegroundColor Green
Write-Host "时间线日志: $logPath" -ForegroundColor Green
exit 0
