# 配对分析：把"两面的降幅"变成"逐请求的配对差异 + 符号检验"
#
# 为什么需要单独一层分析：
#
#	固定轨迹让两面收到**同一条请求**（同一个 trace_index），因此每一对
#	"基线的第 i 条"与"网关的第 i 条"是可配对的观测，而不是两组独立样本。
#	配对之后能回答比"P99 降了多少"更硬的问题：
#	  - 中位请求快了多少毫秒？（中位数对尾部异常值不敏感）
#	  - 有多少比例的请求确实变快了？（符号检验的输入）
#	  - 这个比例在 n 条请求下，能不能排除"纯属噪声"？（二项检验 p 值）
#
#	P99 只反映尾部 1% 的请求，旧数据两轮 P99 降幅 65.8% 与 93.8% 的巨大差异
#	正说明单看分位数容易被少量异常样本主导。配对 + 符号检验不受此影响。
#
# 用法（在 p5-strict-campaign.ps1 跑完之后）：
#	pwsh -File tests/p5-strict-pairs.ps1
#	pwsh -File tests/p5-strict-pairs.ps1 -Phase ttft_2rps

[CmdletBinding()]
param(
    [string]$Dir = '',
    [string]$Phase = '',
    [switch]$IncludeInvalid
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

# -Dir 统一解析为绝对路径：留空或给相对值时一律相对产物目录展开。
if (-not $Dir) {
    $Dir = Join-Path $ArtifactsDir 'strict'
} elseif (-not [System.IO.Path]::IsPathRooted($Dir)) {
    $Dir = Join-Path $ArtifactsDir $Dir
}
$Dir = [System.IO.Path]::GetFullPath($Dir)

function Get-Median {
    param([double[]]$Values)
    if ($null -eq $Values -or $Values.Count -eq 0) { return [double]::NaN }
    $s = @($Values | Sort-Object)
    if ($s.Count -eq 1) { return [double]$s[0] }
    $rank = 0.5 * ($s.Count - 1)
    $lo = [int][math]::Floor($rank); $hi = $lo + 1
    if ($hi -ge $s.Count) { return [double]$s[$s.Count - 1] }
    return [double]$s[$lo] * (1 - ($rank - $lo)) + [double]$s[$hi] * ($rank - $lo)
}

function Get-Avg {
    param([double[]]$Values)
    if ($null -eq $Values -or $Values.Count -eq 0) { return [double]::NaN }
    $sum = 0.0; foreach ($v in $Values) { $sum += $v }
    return $sum / $Values.Count
}

$script:LogFact = @{ 0 = 0.0; 1 = 0.0 }
function Get-LogFactorial([int]$n) {
    if ($script:LogFact.ContainsKey($n)) { return $script:LogFact[$n] }
    $v = (Get-LogFactorial ($n - 1)) + [math]::Log($n)
    $script:LogFact[$n] = $v
    return $v
}

# 双侧符号检验：H0 = 网关变快与变慢的概率相同。
# 用精确二项分布而不是正态近似：n 可能只有几十，近似会低估 p 值。
function Get-SignTestP {
    param([int]$Faster, [int]$Slower)
    $n = $Faster + $Slower
    if ($n -eq 0) { return 1.0 }
    $k = [math]::Max($Faster, $Slower)
    $tail = 0.0
    for ($i = $k; $i -le $n; $i++) {
        $logP = (Get-LogFactorial $n) - (Get-LogFactorial $i) - (Get-LogFactorial ($n - $i)) - $n * [math]::Log(2)
        $tail += [math]::Exp($logP)
    }
    return [math]::Min(1.0, 2.0 * $tail)
}

function Get-Rows {
    param([string]$CsvPath)
    $rows = Import-Csv $CsvPath
    return @($rows | Where-Object {
            $_.warmup -ne 'True' -and $_.in_flight -ne 'True' -and [string]::IsNullOrEmpty($_.error)
        })
}

# 逐请求配对：返回基线/网关两面在同一 trace_index 上的取值
function Get-PairedDeltas {
    param($BaselineRows, $GatewayRows, [string]$Field, [switch]$OnlyGpuPath)

    $gwMap = @{}
    foreach ($r in $GatewayRows) {
        $v = [double]$r.$Field
        if ([double]::IsNaN($v)) { continue }
        if ($OnlyGpuPath) {
            if ($r.cache_status -ne 'MISS' -and $r.cache_status -ne 'BYPASS') { continue }
        }
        $gwMap[[int]$r.trace_index] = $v
    }

    $deltas = @()   # 正数 = 网关更快
    foreach ($r in $BaselineRows) {
        $i = [int]$r.trace_index
        if (-not $gwMap.ContainsKey($i)) { continue }
        $bv = [double]$r.$Field
        if ([double]::IsNaN($bv)) { continue }
        $deltas += ($bv - $gwMap[$i])
    }
    return $deltas
}

if (-not (Test-Path $Dir)) { throw "目录不存在: $Dir（先跑 tests/p5-strict-campaign.ps1）" }

# 默认只分析主测试判为有效的轮次。否则 502、样本数不一致或派发迟到
# 的轮次仍会进入符号检验，产生“统计显著但实验无效”的误导。
$validRuns = $null
$campaignResult = Join-Path $Dir 'strict_campaign_result.json'
if (-not $IncludeInvalid) {
    if (-not (Test-Path $campaignResult)) {
        throw "缺少 $campaignResult，无法识别有效轮次；如确需分析全部原始 CSV，请加 -IncludeInvalid"
    }
    $validRuns = @{}
    $campaign = Get-Content $campaignResult -Raw | ConvertFrom-Json
    foreach ($ph in $campaign.phases) {
        foreach ($round in $ph.rounds) {
            if ($round.valid) {
                $validRuns[("strict_{0}_r{1}" -f $ph.phase, $round.round)] = $true
            }
        }
    }
}

# 收集形如 strict_<phase>_r<N>_<face>.csv 的运行对
$pattern = if ($Phase) { "strict_${Phase}_r*_baseline.csv" } else { 'strict_*_baseline.csv' }
$baselineCsvs = @(Get-ChildItem -Path $Dir -Filter $pattern | Sort-Object Name)
if ($baselineCsvs.Count -eq 0) { throw "在 $Dir 下没找到匹配 $pattern 的基线 CSV" }

$out = @()
Write-Host "`n########## 配对分析（逐请求配对 + 符号检验）##########" -ForegroundColor Cyan
Write-Host "说明: 差值为正 = 网关更快；p 值为双侧精确二项符号检验`n"

foreach ($blCsv in $baselineCsvs) {
    $runName = $blCsv.Name -replace '_baseline\.csv$', ''
    if ($null -ne $validRuns -and -not $validRuns.ContainsKey($runName)) {
        Write-Host "  跳过 $runName：主测试判为无效" -ForegroundColor DarkGray
        continue
    }
    $gwCsv = Join-Path $Dir ($blCsv.Name -replace '_baseline\.csv$', '_gateway.csv')
    if (-not (Test-Path $gwCsv)) {
        Write-Host "  跳过 $($blCsv.Name)：缺少对应的网关 CSV" -ForegroundColor Yellow
        continue
    }

    $blRows = Get-Rows -CsvPath $blCsv.FullName
    $gwRows = Get-Rows -CsvPath $gwCsv

    # 整体口径（含缓存直接满足的请求）
    $allTtft = Get-PairedDeltas -BaselineRows $blRows -GatewayRows $gwRows -Field 'ttft_ms'
    # 同批口径（只有两面都真正进入 GPU 的那批索引）
    $gpuTtft = Get-PairedDeltas -BaselineRows $blRows -GatewayRows $gwRows -Field 'ttft_ms' -OnlyGpuPath
    # TPOT：只比较两面都有逐 Token 时序的同一批索引
    $tpot = @()
    $gwTpot = @{}
    foreach ($r in $gwRows) { if ([double]$r.tpot_ms -gt 0) { $gwTpot[[int]$r.trace_index] = [double]$r.tpot_ms } }
    foreach ($r in $blRows) {
        $i = [int]$r.trace_index
        if ($gwTpot.ContainsKey($i) -and [double]$r.tpot_ms -gt 0) {
            $tpot += ([double]$r.tpot_ms - $gwTpot[$i])
        }
    }

    function Summarize {
        param([double[]]$Deltas, [string]$Name)
        if ($Deltas.Count -eq 0) { return [pscustomobject]@{ metric = $Name; n = 0 } }
        $faster = @($Deltas | Where-Object { $_ -gt 0 }).Count
        $slower = @($Deltas | Where-Object { $_ -lt 0 }).Count
        return [pscustomobject]@{
            metric          = $Name
            n               = $Deltas.Count
            median_delta_ms = [math]::Round((Get-Median $Deltas), 1)
            mean_delta_ms   = [math]::Round((Get-Avg $Deltas), 1)
            faster          = $faster
            slower          = $slower
            faster_pct      = [math]::Round(100.0 * $faster / $Deltas.Count, 1)
            sign_test_p     = [math]::Round((Get-SignTestP -Faster $faster -Slower $slower), 6)
        }
    }

    $name = $runName
    $rows = @(
        (Summarize -Deltas $allTtft -Name 'TTFT 整体'),
        (Summarize -Deltas $gpuTtft -Name 'TTFT 同批(未命中)'),
        (Summarize -Deltas $tpot -Name 'TPOT 同批')
    )

    Write-Host "  [$name]" -ForegroundColor White
    foreach ($r in $rows) {
        if ($r.n -eq 0) { Write-Host "    $($r.metric): 无样本" -ForegroundColor DarkGray; continue }
        $sig = if ($r.sign_test_p -lt 0.05) { '显著' } else { '不显著' }
        Write-Host ("    {0,-18} n={1,-4} 中位差={2,9:N1}ms  均值差={3,9:N1}ms  更快={4,4}/{5,-4}({6,5:N1}%)  p={7,-10} [{8}]" -f `
                $r.metric, $r.n, $r.median_delta_ms, $r.mean_delta_ms, $r.faster, $r.n, $r.faster_pct, $r.sign_test_p, $sig) `
            -ForegroundColor $(if ($r.sign_test_p -lt 0.05 -and $r.median_delta_ms -gt 0) { 'Green' } else { 'Gray' })
    }

    $out += [pscustomobject]@{
        run    = $name
        ttft_all = $rows[0]
        ttft_gpu = $rows[1]
        tpot     = $rows[2]
    }
}

$jsonPath = Join-Path $Dir 'pairs_result.json'
@{ generated_at = (Get-Date).ToString('o'); runs = $out } |
    ConvertTo-Json -Depth 6 | Set-Content $jsonPath -Encoding UTF8
Write-Host "`n配对结果已写入: $jsonPath`n" -ForegroundColor Cyan
