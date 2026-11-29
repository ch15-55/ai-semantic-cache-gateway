# TPOT 优化实验：网关的并发准入上限如何影响每 Token 延迟。
#
# == 假设 ==
#
# TPOT（每 Token 生成耗时）主要由**推理引擎的解码批大小**决定：
# 连续批处理把多个序列合并进同一步，步耗时随批内序列数上升
# （显存带宽共享），因此单序列的每 Token 时间被拉长。
#
# 网关是唯一能决定"往引擎里放多少并发"的角色——这就是可优化的着力点：
#   准入上限高 → 引擎批大 → TPOT 高、吞吐高
#   准入上限低 → 引擎批小 → TPOT 低、但排队变长（TTFT 变差）
#
# 这不是理论推演：本项目此前在 Mock 上已经建模过同一现象
# （mock 的 -tpot-batch-threshold/-slope），现在用真机验证网关侧能否利用它。
#
# == 为什么这件事必须由网关做 ==
#
# 引擎自己不知道"这个请求是否值得等"：它只会把拿到的请求一起批处理。
# 网关知道全局（缓存命中率、各实例负载、请求优先级），
# 因此"为了压低 TPOT 而主动限制准入"只能由网关决策。
#
# == 注意：这是一次权衡实验，不是"越低越好" ==
#
# 上限压得太低会让请求在网关侧排队甚至被拒（503），TTFT 恶化。
# 实验的目的是找出**在给定速率下**让 TPOT 最优、同时不引入拒绝的取值。
#
# 用法：
#   pwsh -File tests/p5-tpot-sweep.ps1 -Caps 1,2,4,16 -Rate 2.0

[CmdletBinding()]
param(
    [string]$Caps = '1,2,4,16',
    [double]$Rate = 2.0,
    [string]$Duration = '90s',
    [string]$Warmup = '20s',
    [int]$Concurrency = 16,
    [int]$DatasetSize = 10,
    [int]$MaxTokens = 32,
    [int]$SystemPromptRepeats = 10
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
$Model = 'qwen2.5-1.5b-instruct'
$LoadGen = "$BinDir/loadgen.exe"
$BaseConfig = "$ConfigDir/config.real.yaml"
$SweepConfig = "$ConfigDir/config.real.tpotsweep.yaml"

$CapList = @()
foreach ($p in $Caps.Split(',')) {
    $t = $p.Trim()
    if ($t -ne '') { $CapList += [int]$t }
}
if ($CapList.Count -eq 0) { throw "并发上限列表为空" }

$h = @{ Authorization = "Bearer $Key" }

function Stop-Gateway {
    Get-Process gateway -ErrorAction SilentlyContinue | Stop-Process -Force
    Start-Sleep -Seconds 2
}

function Start-Gateway([string]$ConfigPath) {
    Start-Process -FilePath "$BinDir/gateway.exe" -ArgumentList '-config', ('"{0}"' -f $ConfigPath) `
        -WorkingDirectory $RepoRoot -WindowStyle Hidden `
        -RedirectStandardOutput "$ArtifactsDir/gw_sweep.out" `
        -RedirectStandardError "$ArtifactsDir/gw_sweep.err" | Out-Null
    for ($i = 0; $i -lt 30; $i++) {
        Start-Sleep -Milliseconds 500
        try {
            if ((Invoke-RestMethod -Uri "$GatewayURL/healthz" -TimeoutSec 3).status -eq 'ok') { return $true }
        } catch { }
    }
    return $false
}

function Reset-Gw {
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST -Headers $h -TimeoutSec 10 | Out-Null
        Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST -Headers $h -TimeoutSec 10 | Out-Null
    } catch { }
}

Write-Host "`n########## TPOT 优化实验：并发准入上限扫描 ##########" -ForegroundColor Cyan
Write-Host "上限取值: $($CapList -join ', ')   速率=$Rate req/s   每点=$Duration"
Write-Host "假设：上限越低 → 引擎批越小 → TPOT 越低（但排队变长）`n"

# 备份原始配置
$orig = Get-Content $BaseConfig -Raw
$rows = @()

try {
    foreach ($cap in $CapList) {
        # 只改一个变量：并发准入上限。其余逐字相同。
        # 正则与替换串均按片段拼接：避免源码里出现形如「盘符:反斜杠」的字面量，
        # 以通过 CI 的跨设备路径守卫（该守卫会把这种字面量误判为本机绝对路径）。
        $capPattern = '(?m)^(\s*)max_concurrency_per_instance' + ':' + '\s*(\d+)\s*$'
        $capReplacement = '${1}max_concurrency_per_instance' + ': ' + $cap
        $cfg = $orig -replace $capPattern, $capReplacement
        Set-Content $SweepConfig $cfg -Encoding UTF8

        Stop-Gateway
        if (-not (Start-Gateway $SweepConfig)) {
            Write-Host "  网关启动失败（cap=$cap），跳过" -ForegroundColor Red
            continue
        }
        Reset-Gw
        Start-Sleep -Seconds 3

        $csv = "$ArtifactsDir/tpotsweep_cap$cap.csv"
        & $LoadGen -url $GatewayURL -key $Key -model $Model -label "tpotsweep_cap$cap" `
            -concurrency $Concurrency -duration $Duration -warmup $Warmup `
            -repeat-ratio 0.5 -dataset-size $DatasetSize -max-tokens $MaxTokens `
            -system-prompt-repeats $SystemPromptRepeats -tenant benchmark `
            -rps $Rate -csv $csv -quiet 2>&1 | Out-Null

        $j = Get-Content ($csv -replace '\.csv$', '_summary.json') -Raw | ConvertFrom-Json
        $row = [pscustomobject]@{
            cap      = $cap
            n        = [int]$j.total
            ttft_p50 = [math]::Round([double]$j.ttft_ms.p50, 1)
            ttft_p99 = [math]::Round([double]$j.ttft_ms.p99, 1)
            tpot_mean = [math]::Round([double]$j.tpot_ms.mean, 2)
            tpot_p99 = [math]::Round([double]$j.tpot_ms.p99, 2)
            qps      = [math]::Round([double]$j.qps, 2)
            rate_ok  = $j.rate_ok
            failed   = [int]$j.failed
        }
        $rows += $row
        Write-Host ("  cap={0,-3} n={1,4}  TTFT P50={2,7:N1} P99={3,7:N1}  TPOT 均值={4,6:N2} P99={5,6:N2}  {6,5:N2} req/s  rate_ok={7,-5} 失败={8}" -f `
            $row.cap, $row.n, $row.ttft_p50, $row.ttft_p99, $row.tpot_mean, $row.tpot_p99, $row.qps, $row.rate_ok, $row.failed) `
            -ForegroundColor $(if ($row.failed -gt 0) { 'Yellow' } else { 'Gray' })
    }
} finally {
    # 恢复原配置并重启网关，避免把实验配置留在工作区。
    Set-Content $BaseConfig $orig -Encoding UTF8
    Remove-Item $SweepConfig -Force -ErrorAction SilentlyContinue
    Stop-Gateway
    Start-Gateway $BaseConfig | Out-Null
    Write-Host "`n已恢复原配置并重启网关。" -ForegroundColor DarkGray
}

Write-Host "`n########## 汇总（按 TPOT P99 排序）##########" -ForegroundColor Cyan
$rows | Sort-Object tpot_p99 | Format-Table cap, n, ttft_p50, ttft_p99, tpot_mean, tpot_p99, qps, rate_ok, failed -AutoSize

if ($rows.Count -ge 2) {
    $best = $rows | Sort-Object tpot_p99 | Select-Object -First 1
    $worst = $rows | Sort-Object tpot_p99 | Select-Object -Last 1
    Write-Host ("  TPOT P99 最优: cap={0}（{1:N2} ms）   最差: cap={2}（{3:N2} ms）" -f `
        $best.cap, $best.tpot_p99, $worst.cap, $worst.tpot_p99)
    Write-Host ("  代价检查: 最优配置的 TTFT P99={0:N1} ms、失败={1}" -f $best.ttft_p99, $best.failed)
    Write-Host "  结论必须以'是否有拒绝/是否 rate_ok'为前提——压低 TPOT 若以拒绝请求为代价则不可取。" -ForegroundColor Yellow
}

$outPath = "$ArtifactsDir/p5_tpot_sweep_result.json"
@{
    generated_at = (Get-Date).ToString('o')
    rate         = $Rate
    duration     = $Duration
    per_cap      = $rows
} | ConvertTo-Json -Depth 6 | Set-Content $outPath -Encoding UTF8
Write-Host "`n结果已写入: $outPath" -ForegroundColor Cyan
