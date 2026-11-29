# 严格复测（Strict Campaign）：把 P5 真机对照做成可复算、可证伪的实验
#
# 为什么重做（评审指出的五点缺陷，逐条对应到本脚本的机制）：
#
#  1. 两面请求序列不同 → **固定轨迹**：预生成一份 JSONL，两面逐条使用相同的
#     Prompt / System / 顺序 / max_tokens / 计划派发时刻。（loadgen -trace）
#  2. 每面开始前没有清空引擎状态 → **每面重启 llama.cpp** 并等 /health 就绪，
#     使 KV cache、slot、调度状态一致；网关面额外清空 L1+L2 缓存与亲和目录。
#  3. 只有一组对照、且基线出现 5 次失败 + 3 个未完成 → **多轮交替**，
#     每轮做**零失败、零未完成**门控；不达标的轮次标记 invalid 并排除出汇总。
#  4. 只测 2 req/s → **多速率**（默认 0.5、1 与 2 req/s）。
#  5. TPOT 拿全体请求对比不可比 → **只比较同一批请求**（两面都真正进入 GPU
#     的那批索引），并另跑 256 Token 输出的相位。
#
# 三个"设计保证"（不是靠运气）：
#   - 轨迹是有限集合、跑完为止 → in_flight 在结构上不可能出现；
#   - 轨迹自带计划时刻 → 两面收到的请求数严格相同，跑得快的一面不会多收请求；
#   - 派发迟到量被逐条记录 → "这个面撑不住该速率"变成一条数据，而不是猜测。
#
# 用法：
#   pwsh -File tests/p5-strict-campaign.ps1 -Quick      # 约 2 分钟，验证链路
#   pwsh -File tests/p5-strict-campaign.ps1             # 默认：2/1/0.5 req/s 各 3 轮 + 256Token TPOT 3 轮
#   pwsh -File tests/p5-strict-campaign.ps1 -Rounds 5 -Rates 2.0 -SkipTpot
#
# 关于速率为什么这么选：2 req/s 已经是单卡引擎的饱和点（509 Token 提示词 +
# 32 Token 输出 ≈ 1.0~1.1s/请求，-np 4 容量约 2 req/s）。只测饱和点会把
# "饱和区排队消失"的收益误当成网关的普遍能力；1 与 0.5 req/s 用来给出对照，
# 让"未饱和时还剩多少收益"成为可回答的问题。

[CmdletBinding()]
param(
    # TTFT 相位
    # 速率分层是结论成立与否的关键：2 req/s 已经是单卡引擎的饱和点
    # （509 Token 提示词 + 32 Token 输出 ≈ 1.0~1.1s/请求，-np 4 容量约 2 req/s），
    # 只测这一个点得到的降幅是"饱和区"降幅，无法回答"未饱和时还剩多少"。
    # 0.5 / 1 / 2 三档正好给出"未饱和 → 接近饱和 → 饱和"的过渡。
    [int]$Rounds = 3,
    [double[]]$Rates = @(2.0, 1.0, 0.5),
    [switch]$SkipTtft,
    [string]$Duration = '3m',
    [string]$Warmup = '30s',
    [double]$RepeatRatio = 0.5,
    [int]$DatasetSize = 10,
    [int]$MaxTokens = 32,
    [int]$PrefixPool = 1,
    [int]$SystemPromptRepeats = 10,
    # 并发：按 速率 × 单请求耗时 × 2 估。32 Token 约 1.3s/请求，4 req/s 需要
    # 约 10 个在途；给足余量，否则 worker 成为瓶颈会伪装成"后端慢"。
    [int]$Concurrency = 24,
    # TPOT 相位（长输出、低速率：256 Token × 约 30ms/Token ≈ 8s/请求）
    [int]$TpotRounds = 3,
    # 默认保持在长输出吞吐上限以下。实测 0.5 req/s 会使本机 4060
    # 在 256 Token 输出下积压，得到的是“缓存卸载过载”的收益而非纯 TPOT 差异。
    [double]$TpotRate = 0.1,
    [int]$TpotMaxTokens = 256,
    [string]$TpotDuration = '3m',
    [int]$TpotConcurrency = 24,
    [switch]$SkipTpot,
    [switch]$Quick,
    # 调试用：不重启引擎（此时两面的引擎状态不同，结果不可作为结论）
    [switch]$SkipEngineRestart,
    # 任一面的派发迟到 P99 超过该值，说明 loadgen worker 已全部被占满，
    # 实际供给没有按计划时刻送达；该轮不能作为受控结论。
    [double]$MaxDispatchLagP99Ms = 1000,
    [string]$OutputDir = '',
    # 复测结束后把网关/基线恢复到 Mock 环境（复测期间它们指向真机引擎）
    [switch]$RestoreAfter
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

# -OutputDir 统一解析为绝对路径：留空或给相对值时一律相对产物目录展开。
if (-not $OutputDir) {
    $OutputDir = Join-Path $ArtifactsDir 'strict'
} elseif (-not [System.IO.Path]::IsPathRooted($OutputDir)) {
    $OutputDir = Join-Path $ArtifactsDir $OutputDir
}
$OutputDir = [System.IO.Path]::GetFullPath($OutputDir)

if ($Quick) {
    $Rounds = 1
    $Rates = @(2.0)
    $Duration = '40s'
    $Warmup = '10s'
    $SkipTpot = $true
}

# ---------------------------------------------------------------- 常量与路径
$GatewayURL = 'http://127.0.0.1:8080'
$BaselineURL = 'http://127.0.0.1:8090'
$Key = 'sk-dev-local-only'
$Model = 'qwen2.5-1.5b-instruct'
$LoadGen = "$BinDir/loadgen.exe"
$GatewayExe = "$BinDir/gateway.exe"
$BaselineExe = "$BinDir/baseline.exe"
$RealConfig = "$ConfigDir/config.real.yaml"
$DevConfig = "$ConfigDir/config.dev.yaml"

# 真机引擎（llama.cpp）的位置由环境变量提供绝对路径：
# 仓库内不得内置任何本机盘符或用户目录（见 docs/governance/path-and-naming-standard.md）。
# 未提供时，真机相位的启动会被明确拒绝，而不是悄悄用一个错误路径去跑。
$LlamaExe = if ($env:MAAS_GATEWAY_LLAMA_EXE) { [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_LLAMA_EXE) } else { '' }
$LlamaModel = if ($env:MAAS_GATEWAY_LLAMA_MODEL) { [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_LLAMA_MODEL) } else { '' }
$LlamaPort = 8000
$LlamaCtx = 4096
$LlamaSlots = 4

$Dir = $OutputDir
New-Item -ItemType Directory -Force -Path $Dir | Out-Null
$H = @{ Authorization = "Bearer $Key" }

$script:Log = New-Object System.Collections.Generic.List[string]
# 注意参数名不要与局部变量重名：PowerShell 变量名**大小写不敏感**，
# 所以 `$rounds = @()` 实际是给 [int]$Rounds 赋值，会抛
# "无法将 System.Object[] 转换为 System.Int32"。轮次列表因此叫 $roundList。
function Say([string]$msg, [string]$Color = 'Gray') {
    Write-Host $msg -ForegroundColor $Color
    $script:Log.Add($msg)
}

# ---------------------------------------------------------------- 基础工具
function Get-Pct {
    param([double[]]$Values, [double]$P)
    if ($null -eq $Values -or $Values.Count -eq 0) { return [double]::NaN }
    $s = @($Values | Sort-Object)
    if ($s.Count -eq 1) { return [double]$s[0] }
    $rank = ($P / 100.0) * ($s.Count - 1)
    $lo = [int][math]::Floor($rank)
    $hi = $lo + 1
    if ($hi -ge $s.Count) { return [double]$s[$s.Count - 1] }
    $frac = $rank - $lo
    return [double]$s[$lo] * (1 - $frac) + [double]$s[$hi] * $frac
}

function Get-Avg {
    param([double[]]$Values)
    if ($null -eq $Values -or $Values.Count -eq 0) { return [double]::NaN }
    $sum = 0.0; foreach ($v in $Values) { $sum += $v }
    return $sum / $Values.Count
}

function Get-Median { param([double[]]$Values) return (Get-Pct -Values $Values -P 50) }

function R1 { param($v) if ($null -eq $v -or [double]::IsNaN([double]$v)) { return '' } return [math]::Round([double]$v, 1) }
function R2 { param($v) if ($null -eq $v -or [double]::IsNaN([double]$v)) { return '' } return [math]::Round([double]$v, 2) }

# 降幅：正数=网关更快。分母为 0 时返回 NaN，避免出现"降低 0%"这种假结论。
function Get-Reduction {
    param([double]$Base, [double]$Gw)
    if ([double]::IsNaN($Base) -or [double]::IsNaN($Gw) -or $Base -le 0) { return [double]::NaN }
    return ($Base - $Gw) / $Base * 100.0
}

function Wait-PortState {
    param([int]$Port, [int]$TimeoutSec = 60, [switch]$Closed)
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        # Get-NetTCPConnection 在受限 Windows 会话里可能因权限不足而静默返回空，
        # 导致“服务已监听但脚本等到超时”。直接做本机 TCP 连接更可靠，也不需要
        # 查询其他进程的系统级连接表。
        $client = [System.Net.Sockets.TcpClient]::new()
        try {
            $task = $client.ConnectAsync('127.0.0.1', $Port)
            $busy = $task.Wait(250) -and $client.Connected
        } catch {
            $busy = $false
        } finally {
            $client.Dispose()
        }
        if ($Closed -and -not $busy) { return $true }
        if (-not $Closed -and $busy) { return $true }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

function Stop-PortOwners {
    param([int[]]$Ports)
    foreach ($p in $Ports) {
        $conns = Get-NetTCPConnection -State Listen -LocalPort $p -ErrorAction SilentlyContinue
        foreach ($c in $conns) {
            Stop-Process -Id $c.OwningProcess -Force -ErrorAction SilentlyContinue
        }
    }
}

function Stop-Llama {
    Get-Process -Name 'llama-server' -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
    Stop-PortOwners -Ports @($LlamaPort)
    [void](Wait-PortState -Port $LlamaPort -TimeoutSec 30 -Closed)
}

function Start-Llama {
    param([string]$Tag)
    if ($SkipEngineRestart) {
        if (-not (Wait-PortState -Port $LlamaPort -TimeoutSec 5)) {
            throw "引擎未运行，但指定了 -SkipEngineRestart"
        }
        return
    }
    $out = Join-Path $Dir "llama_$Tag.out"
    $err = Join-Path $Dir "llama_$Tag.err"
    $llamaArgs = @('-m', ('"{0}"' -f $LlamaModel), '-c', "$LlamaCtx", '-ngl', '99',
        '--host', '127.0.0.1', '--port', "$LlamaPort", '--jinja', '-np', "$LlamaSlots",
        # --metrics：启用 Prometheus 指标端点。llama.cpp 默认**不启用**，
        # 此时 /metrics 返回 501，网关侧 GPU/运行数/队列三路信号全部不可用，
        # 智能路由退化成盲选——这个坑在真机上真实发生过，因此固化在这里。
        '--metrics')
    Start-Process -FilePath $LlamaExe -ArgumentList $llamaArgs -WindowStyle Hidden `
        -RedirectStandardOutput $out -RedirectStandardError $err | Out-Null

    # llama.cpp 在模型加载完成前 /health 返回 503，就绪后才 200。
    # 必须等到 200 再压：否则前几条请求测的是"冷加载"，而两面冷启动速度不同，
    # 差异会被算进 TTFT。
    $deadline = (Get-Date).AddSeconds(180)
    while ((Get-Date) -lt $deadline) {
        try {
            $r = Invoke-WebRequest -Uri "http://127.0.0.1:$LlamaPort/health" -TimeoutSec 3
            if ($r.StatusCode -eq 200) { return }
        } catch { }
        Start-Sleep -Milliseconds 500
    }
    throw "llama.cpp 在 180 秒内未就绪（见 $err）"
}

function Reset-Gateway {
    # 清 L1 + L2（Reset 内部 PurgeAll，含 Redis）+ 亲和目录 + 实例统计。
    #
    # 这一步是轨迹复用的前提：轨迹里的"新请求"是确定性的，同一份轨迹第二次
    # 回放时它们**已经在缓存里**了。若不清空，它们会从 MISS 变成 HIT，
    # 实验形态被无声改变（实测踩过：第二次回放命中率 100%）。
    try {
        Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST -Headers $H -TimeoutSec 15 | Out-Null
        Invoke-RestMethod -Uri "$GatewayURL/debug/instances?action=reset" -Method POST -Headers $H -TimeoutSec 15 | Out-Null
        return $true
    } catch {
        Say "  [警告] 缓存重置失败: $($_.Exception.Message)" 'Yellow'
        return $false
    }
}

function Start-Faces {
    param([switch]$UseReal)
    # 这两个进程都是本项目测试专用服务。按进程名关闭可避免受限会话无法从
    # Get-NetTCPConnection 取到 OwningProcess 时遗留旧实例、继而 bind 失败。
    Get-Process -Name 'gateway', 'baseline' -ErrorAction SilentlyContinue |
        Stop-Process -Force -ErrorAction SilentlyContinue
    Stop-PortOwners -Ports @(8080, 8090)
    [void](Wait-PortState -Port 8080 -TimeoutSec 20 -Closed)
    [void](Wait-PortState -Port 8090 -TimeoutSec 20 -Closed)
    Start-Sleep -Milliseconds 500

    # 日志名带时间戳。固定名字有一个真实的坑：复测结束后手动重启一次网关，
    # 就会把整轮的访问日志**截断覆盖**（事后想核对缓存分层统计时才发现日志没了）。
    # CSV 与汇总不受影响，但诊断信息不可再得。
    $stamp = (Get-Date).ToString('yyyyMMdd_HHmmss')
    $gwOut = Join-Path $Dir "gw_$stamp.out"
    $blErrPath = Join-Path $Dir "bl_$stamp.err"

    $cfg = if ($UseReal) { $RealConfig } else { $DevConfig }
    Start-Process -FilePath $GatewayExe -ArgumentList @('-config', ('"{0}"' -f $cfg)) -WindowStyle Hidden `
        -RedirectStandardOutput $gwOut -RedirectStandardError (Join-Path $Dir "gw_$stamp.err") | Out-Null

    # 基线 = 直连推理引擎的朴素轮询转发器（无缓存 / 无调度 / 无熔断）。
    # 两面共用同一个引擎，差别才只剩"网关做了什么"。
    $backends = if ($UseReal) { "http://127.0.0.1:$LlamaPort" } else { 'http://127.0.0.1:9001,http://127.0.0.1:9002' }
    Start-Process -FilePath $BaselineExe -ArgumentList @('-addr', '127.0.0.1:8090', '-backends', $backends) -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $Dir "bl_$stamp.out") -RedirectStandardError $blErrPath | Out-Null

    if (-not (Wait-PortState -Port 8080 -TimeoutSec 30)) { throw "网关未在 30 秒内监听 8080" }
    if (-not (Wait-PortState -Port 8090 -TimeoutSec 30)) { throw "基线未在 30 秒内监听 8090" }

    # 断言基线确实指向真机引擎。这是差点踩到的坑：基线指向 Mock（9001/9002）
    # 而网关指向 llama.cpp 时，"真机对照"比的是两个不同的后端，结论毫无意义。
    $blErr = Get-Content $blErrPath -Raw -ErrorAction SilentlyContinue
    if ($UseReal -and $blErr -notmatch [regex]::Escape(":$LlamaPort")) {
        throw "基线未指向真机引擎 $LlamaPort，启动横幅为: $blErr"
    }
    Say "  网关访问日志: $gwOut（带时间戳，避免被后续重启覆盖）" 'DarkGray'

    # 断言网关跑的是真机配置：dev 配置的模型列表里有 mock-small。
    try {
        $models = Invoke-RestMethod -Uri "$GatewayURL/v1/models" -Headers $H -TimeoutSec 10
        $ids = @($models.data | ForEach-Object { $_.id })
        if ($UseReal -and ($ids -contains 'mock-small')) {
            throw "网关跑的是 Dev/Mock 配置（模型列表含 mock-small），不是 $RealConfig"
        }
    } catch [System.Net.WebException] {
        throw "网关健康检查失败: $($_.Exception.Message)"
    }
    Start-Sleep -Seconds 1
}

function Get-Rows {
    param([string]$CsvPath)
    if (-not (Test-Path $CsvPath)) { return @() }
    $rows = Import-Csv $CsvPath
    # 预热、失败、未完成样本不参与统计（与 loadgen 内部口径一致）。
    return @($rows | Where-Object {
            $_.warmup -ne 'True' -and $_.in_flight -ne 'True' -and [string]::IsNullOrEmpty($_.error)
        })
}

function Get-CacheStats {
    # 读取网关自报的缓存分层统计。
    #
    # 为什么每轮都要采一次：严格复测第 1 轮出现过"重复请求命中率只有 93.7%"
    # 却查不出原因的情况。分层统计能直接把"条目过期"与"回源未命中"对上：
    # 若 l1.Expired > 0 而 l2.Hits == 0，说明 L1 条目在配置 TTL 之前就失效，
    # 且 L2 没有兜住，于是每一次过期都变成一次真实回源。
    # 这比只看命中率更能定位问题。
    try { return Invoke-RestMethod -Uri "$GatewayURL/debug/cache" -Headers $H -TimeoutSec 20 } catch { return $null }
}

function Invoke-Face {
    param([string]$Face, [string]$Trace, [string]$Tag, [int]$Concurrency, [double]$Rate)

    $csv = Join-Path $Dir "$Tag.csv"
    $log = Join-Path $Dir "$Tag.log"
    $url = if ($Face -eq 'gateway') { $GatewayURL } else { $BaselineURL }

    $lgArgs = @('-trace', $Trace, '-url', $url, '-key', $Key, '-model', $Model,
        '-concurrency', "$Concurrency", '-rps', "$Rate", '-label', $Tag, '-csv', $csv)
    & $LoadGen @lgArgs *>&1 | Tee-Object -FilePath $log | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "loadgen 失败（$Tag），见 $log" }

    return @{
        Csv     = $csv
        Summary = ($csv -replace '\.csv$', '_summary.json')
        Log     = $log
    }
}

# ---------------------------------------------------------------- 相位计划
$phases = @()
if (-not $SkipTtft) {
    foreach ($r in $Rates) {
        $phases += [pscustomobject]@{
            Name        = "ttft_{0}rps" -f $r
            Kind        = 'ttft'
            Rate        = [double]$r
            MaxTokens   = $MaxTokens
            Duration    = $Duration
            Warmup      = $Warmup
            Rounds      = $Rounds
            Concurrency = $Concurrency
        }
    }
}
if (-not $SkipTpot) {
    $phases += [pscustomobject]@{
        Name        = "tpot_{0}tok" -f $TpotMaxTokens
        Kind        = 'tpot'
        Rate        = [double]$TpotRate
        MaxTokens   = $TpotMaxTokens
        Duration    = $TpotDuration
        Warmup      = $Warmup
        Rounds      = $TpotRounds
        Concurrency = $TpotConcurrency
    }
}
if ($phases.Count -eq 0) { throw '没有可运行的相位：-SkipTtft 与 -SkipTpot 不能同时指定' }

Say "`n########## 严格复测（固定轨迹 + 每面重启引擎 + 交替顺序）##########" 'Cyan'
Say ("相位: " + (($phases | ForEach-Object { "$($_.Name)[$($_.Rounds)轮×2面×$($_.Duration)]" }) -join '  '))
$restartNote = if ($SkipEngineRestart) { '否（调试模式，结果不可作为结论）' } else { '是（每面重启并等 /health 就绪）' }
Say "每面重启引擎: $restartNote"
Say "输出目录: $Dir"

Say "`n[1/2] 启动两个面（网关 $RealConfig / 基线直连 :$LlamaPort）..." 'Yellow'
Start-Faces -UseReal
Say "  两面已就绪，基线已确认直连 :$LlamaPort" 'Green'

# ---------------------------------------------------------------- 主循环
$phaseResults = @()
foreach ($ph in $phases) {
    Say "`n================ 相位 $($ph.Name) ================" 'Cyan'
    $trace = Join-Path $Dir ("trace_{0}.jsonl" -f $ph.Name)
    if (Test-Path $trace) { Remove-Item $trace -Force }

    & $LoadGen -trace-out $trace -rps $ph.Rate -duration $ph.Duration -warmup $ph.Warmup `
        -repeat-ratio $RepeatRatio -dataset-size $DatasetSize -max-tokens $ph.MaxTokens `
        -system-prompt-repeats $SystemPromptRepeats -prefix-pool $PrefixPool 2>&1 |
        Tee-Object -FilePath (Join-Path $Dir ("tracegen_{0}.log" -f $ph.Name)) | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "轨迹生成失败: $($ph.Name)" }

    $traceHash = (Get-FileHash $trace).Hash
    Say "  轨迹 sha256=$($traceHash.Substring(0, 16))…  （两面共用同一份文件）" 'DarkGray'

    $roundList = @()
    for ($round = 1; $round -le $ph.Rounds; $round++) {
        # 交替顺序，抵消时间漂移（GPU 温度、显存碎片、Redis 状态）。
        # 旧数据首轮降 65.8%、次轮降 93.8%，差距之大一部分正是"顺序固定"
        # 叠加"基线不稳定"造成的；交替 + 门控就是为了让这类问题暴露出来。
        $order = if ($round % 2 -eq 1) { @('baseline', 'gateway') } else { @('gateway', 'baseline') }
        Say "`n  --- 第 $round 轮（顺序: $($order -join ' → ')）---" 'White'

        $faces = @{}
        foreach ($face in $order) {
            $tag = "strict_{0}_r{1}_{2}" -f $ph.Name, $round, $face
            $t0 = Get-Date

            if (-not $SkipEngineRestart) { Stop-Llama; Start-Llama -Tag $tag }
            if ($face -eq 'gateway') { [void](Reset-Gateway) }
            Start-Sleep -Seconds 2

            $run = Invoke-Face -Face $face -Trace $trace -Tag $tag -Concurrency $ph.Concurrency -Rate $ph.Rate
            $wall = ((Get-Date) - $t0).TotalSeconds

            $j = Get-Content $run.Summary -Raw | ConvertFrom-Json
            $rows = Get-Rows -CsvPath $run.Csv
            # 网关面跑完后立刻采一次分层统计（重置发生在本次运行之前，
            # 因此这里的计数就是本次运行期间累积的）。
            $stats = if ($face -eq 'gateway') { Get-CacheStats } else { $null }
            $faces[$face] = [pscustomobject]@{
                Tag = $tag; Csv = $run.Csv; Summary = $run.Summary; Log = $run.Log
                Rows = $rows; Json = $j; WallSec = $wall; Stats = $stats
            }

            $ttft = @($rows | ForEach-Object { [double]$_.ttft_ms })
            Say ("    {0,-8} n={1,-4} 失败={2} 未完成={3} P50={4,8:N1}ms P99={5,9:N1}ms 迟到P99={6,7:N1}ms 命中={7}" -f `
                    $face, $rows.Count, $j.failed, $j.in_flight,
                (Get-Pct -Values $ttft -P 50), (Get-Pct -Values $ttft -P 99),
                $j.trace.dispatch_lag_p99, $j.cache.hit) `
                -Color $(if ($face -eq 'gateway') { 'Green' } else { 'Gray' })
        }

        $bl = $faces['baseline']; $gw = $faces['gateway']
        $blRows = @($bl.Rows); $gwRows = @($gw.Rows)

        # --- 整体 TTFT（端到端体验：含被缓存直接满足的请求）---
        $blTtft = @($blRows | ForEach-Object { [double]$_.ttft_ms })
        $gwTtft = @($gwRows | ForEach-Object { [double]$_.ttft_ms })

        # --- 真正进入 GPU 的那批请求。---
        # 网关侧 MISS/BYPASS 才真正打到引擎；命中请求整条链路都被跳过。
        # 把基线限制在**同一批索引**上，是"两面比的是同一批请求"的落点。
        $gpuIdx = @{}
        foreach ($r in $gwRows) {
            if ($r.cache_status -eq 'MISS' -or $r.cache_status -eq 'BYPASS') { $gpuIdx[[int]$r.trace_index] = $true }
        }
        $blGpu = @($blRows | Where-Object { $gpuIdx.ContainsKey([int]$_.trace_index) })
        $gwGpu = @($gwRows | Where-Object { $gpuIdx.ContainsKey([int]$_.trace_index) })
        $blGpuTtft = @($blGpu | ForEach-Object { [double]$_.ttft_ms })
        $gwGpuTtft = @($gwGpu | ForEach-Object { [double]$_.ttft_ms })

        # --- TPOT：只比较两面**都**拿到了逐 Token 时序的同一批索引。---
        # 缓冲命中没有逐 Token 序列（一次性回放），所以它们的 TPOT 为空；
        # 若拿"网关剩余请求的 TPOT"去比"基线全体请求的 TPOT"，比的是两批样本。
        $gwTpotMap = @{}
        foreach ($r in $gwRows) {
            if ([double]$r.tpot_ms -gt 0) { $gwTpotMap[[int]$r.trace_index] = [double]$r.tpot_ms }
        }
        $blTpotPairs = @(); $gwTpotPairs = @()
        foreach ($r in $blRows) {
            $i = [int]$r.trace_index
            if ($gwTpotMap.ContainsKey($i) -and [double]$r.tpot_ms -gt 0) {
                $blTpotPairs += [double]$r.tpot_ms
                $gwTpotPairs += $gwTpotMap[$i]
            }
        }

        # --- 协议校验 ---
        $gwRep = @($gwRows | Where-Object { $_.kind -eq 'repeat' })
        $gwNew = @($gwRows | Where-Object { $_.kind -eq 'new' })
        $repHit = if ($gwRep.Count -gt 0) {
            @($gwRep | Where-Object { $_.cache_status -eq 'HIT' -or $_.cache_status -eq 'MERGED' }).Count / $gwRep.Count
        } else { 1.0 }
        $newMiss = if ($gwNew.Count -gt 0) {
            @($gwNew | Where-Object { $_.cache_status -eq 'MISS' -or $_.cache_status -eq 'BYPASS' }).Count / $gwNew.Count
        } else { 1.0 }

        $reasons = @()
        foreach ($side in @(@('基线', $bl), @('网关', $gw))) {
            if ([int]$side[1].Json.failed -ne 0) { $reasons += "$($side[0])失败 $($side[1].Json.failed) 次" }
            if ([int]$side[1].Json.in_flight -ne 0) { $reasons += "$($side[0])未完成 $($side[1].Json.in_flight) 条" }
            if (-not $side[1].Json.rate_ok) { $reasons += "$($side[0])供给速率未达标" }
            if ([double]$side[1].Json.trace.dispatch_lag_p99 -gt $MaxDispatchLagP99Ms) {
                $reasons += "$($side[0])派发迟到 P99=$([math]::Round([double]$side[1].Json.trace.dispatch_lag_p99, 0))ms，超过门限 $MaxDispatchLagP99Ms ms"
            }
        }
        if ($blRows.Count -ne $gwRows.Count) { $reasons += "两面样本数不同（$($blRows.Count) vs $($gwRows.Count)）" }
        if ($repHit -lt 0.95) {
            $why = "重复请求命中率仅 $([math]::Round($repHit * 100, 1))%"
            if ($gw.Stats) {
                # 把"为什么没命中"直接写进原因里：L1 过期且 L2 未兜住，
                # 与"预热没覆盖"是完全不同的两件事，修法也不同。
                $why += "（L1 过期 $($gw.Stats.l1.Expired) 次、驱逐 $($gw.Stats.l1.Evictions) 次、L2 命中 $($gw.Stats.l2.Hits) 次）"
            }
            $reasons += $why
        }
        if ($newMiss -lt 0.95) { $reasons += "新请求未走未命中路径（$([math]::Round($newMiss * 100, 1))%），轨迹复用导致缓存泄漏" }

        $warn = @()
        if ([double]$bl.Json.trace.dispatch_lag_p99 -gt 1000) {
            $warn += "基线迟到 P99=$([math]::Round([double]$bl.Json.trace.dispatch_lag_p99, 0))ms（已积压）"
        }
        if ([double]$gw.Json.trace.dispatch_lag_p99 -gt 1000) {
            $warn += "网关迟到 P99=$([math]::Round([double]$gw.Json.trace.dispatch_lag_p99, 0))ms（已积压）"
        }

        $entry = [pscustomobject]@{
            round           = $round
            order           = ($order -join '>')
            valid           = ($reasons.Count -eq 0)
            invalid_reasons = $reasons
            warnings        = $warn
            samples         = $blRows.Count
            baseline        = [pscustomobject]@{
                n = $blRows.Count; failed = [int]$bl.Json.failed; in_flight = [int]$bl.Json.in_flight
                rate_ok = $bl.Json.rate_ok; wall_s = [math]::Round($bl.WallSec, 1)
                ttft_mean = Get-Avg $blTtft; ttft_p50 = Get-Pct $blTtft 50; ttft_p99 = Get-Pct $blTtft 99
                tpot_mean = Get-Avg $blTpotPairs; lag_p99 = [double]$bl.Json.trace.dispatch_lag_p99
            }
            gateway         = [pscustomobject]@{
                n = $gwRows.Count; failed = [int]$gw.Json.failed; in_flight = [int]$gw.Json.in_flight
                rate_ok = $gw.Json.rate_ok; wall_s = [math]::Round($gw.WallSec, 1)
                ttft_mean = Get-Avg $gwTtft; ttft_p50 = Get-Pct $gwTtft 50; ttft_p99 = Get-Pct $gwTtft 99
                tpot_mean = Get-Avg $gwTpotPairs; lag_p99 = [double]$gw.Json.trace.dispatch_lag_p99
                hit = [int]$gw.Json.cache.hit; miss = [int]$gw.Json.cache.miss; bypass = [int]$gw.Json.cache.bypass
                repeat_hit_rate = [math]::Round($repHit, 4); new_miss_rate = [math]::Round($newMiss, 4)
                # 分层统计（用于解释命中率异常）
                l1_expired = if ($gw.Stats) { [int]$gw.Stats.l1.Expired } else { -1 }
                l1_evictions = if ($gw.Stats) { [int]$gw.Stats.l1.Evictions } else { -1 }
                l1_entries = if ($gw.Stats) { [int]$gw.Stats.l1.Entries } else { -1 }
                l2_hits = if ($gw.Stats) { [int]$gw.Stats.l2.Hits } else { -1 }
                l2_misses = if ($gw.Stats) { [int]$gw.Stats.l2.Misses } else { -1 }
                store_errors = if ($gw.Stats) { [int]$gw.Stats.store_errors } else { -1 }
            }
            # 整体口径：端到端（含缓存直接满足的请求）
            overall         = [pscustomobject]@{
                bl_p50 = Get-Pct $blTtft 50; gw_p50 = Get-Pct $gwTtft 50
                p50_reduction_pct = Get-Reduction (Get-Pct $blTtft 50) (Get-Pct $gwTtft 50)
                bl_p99 = Get-Pct $blTtft 99; gw_p99 = Get-Pct $gwTtft 99
                p99_reduction_pct = Get-Reduction (Get-Pct $blTtft 99) (Get-Pct $gwTtft 99)
                bl_mean = Get-Avg $blTtft; gw_mean = Get-Avg $gwTtft
                mean_reduction_pct = Get-Reduction (Get-Avg $blTtft) (Get-Avg $gwTtft)
            }
            # 同批请求口径：只比两面都真正进入 GPU 的那批索引
            gpu_subset      = [pscustomobject]@{
                n = $blGpu.Count
                bl_p50 = Get-Pct $blGpuTtft 50; gw_p50 = Get-Pct $gwGpuTtft 50
                p50_reduction_pct = Get-Reduction (Get-Pct $blGpuTtft 50) (Get-Pct $gwGpuTtft 50)
                bl_p99 = Get-Pct $blGpuTtft 99; gw_p99 = Get-Pct $gwGpuTtft 99
                p99_reduction_pct = Get-Reduction (Get-Pct $blGpuTtft 99) (Get-Pct $gwGpuTtft 99)
                bl_mean = Get-Avg $blGpuTtft; gw_mean = Get-Avg $gwGpuTtft
                mean_reduction_pct = Get-Reduction (Get-Avg $blGpuTtft) (Get-Avg $gwGpuTtft)
            }
            # TPOT 口径：同批索引、两面都有逐 Token 时序
            # reduction_pct 为正表示**网关的 TPOT 更低（解码更快）**；
            # 与旧脚本的 tpot_change_pct 符号相反（旧脚本负值才是改善），
            # 这里统一成"正=更好"，避免在报告里出现符号歧义。
            tpot_matched    = [pscustomobject]@{
                n = $blTpotPairs.Count
                bl_mean = Get-Avg $blTpotPairs; gw_mean = Get-Avg $gwTpotPairs
                reduction_pct = Get-Reduction (Get-Avg $blTpotPairs) (Get-Avg $gwTpotPairs)
                bl_p50 = Get-Pct $blTpotPairs 50; gw_p50 = Get-Pct $gwTpotPairs 50
                bl_p99 = Get-Pct $blTpotPairs 99; gw_p99 = Get-Pct $gwTpotPairs 99
            }
        }
        $roundList += $entry

        $status = if ($entry.valid) { '有效' } else { '无效' }
        $color = if ($entry.valid) { 'Green' } else { 'Red' }
        Say ("    整体 P99 降幅 {0,6:N1}%   同批请求 P99 降幅 {1,6:N1}%   TPOT 降幅 {2,6:N1}%   [{3}]" -f `
                $entry.overall.p99_reduction_pct, $entry.gpu_subset.p99_reduction_pct,
            $entry.tpot_matched.reduction_pct, $status) -Color $color
        foreach ($rsn in $reasons) { Say "      × $rsn" 'Red' }
        foreach ($w in $warn) { Say "      ! $w" 'Yellow' }
    }

    # --- 相位汇总：只用有效轮次；报中位数而不是均值（均值会被单轮异常值主导）---
    $valid = @($roundList | Where-Object { $_.valid })
    $agg = [pscustomobject]@{
        phase            = $ph.Name
        kind             = $ph.Kind
        rate             = $ph.Rate
        max_tokens       = $ph.MaxTokens
        duration         = $ph.Duration
        rounds_total     = $roundList.Count
        rounds_valid     = $valid.Count
        trace_sha256     = $traceHash
        overall_p50_red_median = Get-Median @($valid | ForEach-Object { [double]$_.overall.p50_reduction_pct })
        overall_p99_red_median = Get-Median @($valid | ForEach-Object { [double]$_.overall.p99_reduction_pct })
        overall_mean_red_median = Get-Median @($valid | ForEach-Object { [double]$_.overall.mean_reduction_pct })
        gpu_p50_red_median = Get-Median @($valid | ForEach-Object { [double]$_.gpu_subset.p50_reduction_pct })
        gpu_p99_red_median = Get-Median @($valid | ForEach-Object { [double]$_.gpu_subset.p99_reduction_pct })
        gpu_mean_red_median = Get-Median @($valid | ForEach-Object { [double]$_.gpu_subset.mean_reduction_pct })
        tpot_reduction_median = Get-Median @($valid | ForEach-Object { [double]$_.tpot_matched.reduction_pct })
        # 符号检验的计数：有效轮次里网关更快/更慢的轮数
        rounds_gateway_faster_overall = @($valid | Where-Object { $_.overall.p99_reduction_pct -gt 0 }).Count
        rounds_gateway_faster_gpu = @($valid | Where-Object { $_.gpu_subset.p99_reduction_pct -gt 0 }).Count
        rounds_tpot_lower = @($valid | Where-Object { $_.tpot_matched.reduction_pct -gt 0 }).Count
        rounds               = $roundList
    }
    $phaseResults += $agg

    Say ("`n  相位汇总（{0}/{1} 轮有效）: 整体 P99 降幅中位数 {2:N1}%   同批请求 P99 降幅中位数 {3:N1}%   TPOT 变化中位数 {4:N1}%" -f `
            $agg.rounds_valid, $agg.rounds_total, $agg.overall_p99_red_median,
        $agg.gpu_p99_red_median, $agg.tpot_reduction_median) 'Cyan'
}

# ---------------------------------------------------------------- 落盘
$resultDoc = [pscustomobject]@{
    generated_at = (Get-Date).ToString('o')
    protocol     = [pscustomobject]@{
        fixed_trace         = $true
        engine_restart      = (-not $SkipEngineRestart)
        alternating_order   = $true
        cache_reset_per_face = $true
        zero_failure_gate   = $true
        rates               = $Rates
        skip_ttft           = [bool]$SkipTtft
        tpot_phase          = (-not $SkipTpot)
        repeat_ratio        = $RepeatRatio
        max_dispatch_lag_p99_ms = $MaxDispatchLagP99Ms
        llama               = [pscustomobject]@{
            exe = $LlamaExe; model = $LlamaModel; ctx = $LlamaCtx; slots = $LlamaSlots
        }
        dataset_size        = $DatasetSize
        prefix_pool         = $PrefixPool
        system_prompt_repeats = $SystemPromptRepeats
    }
    phases       = $phaseResults
}
$jsonPath = Join-Path $Dir 'strict_campaign_result.json'
$resultDoc | ConvertTo-Json -Depth 10 | Set-Content $jsonPath -Encoding UTF8
Set-Content (Join-Path $Dir 'strict_campaign.log') -Value ($script:Log -join "`r`n") -Encoding UTF8

# Markdown 报告：让结论可以被人直接读，也能被逐条核对回 CSV。
$md = New-Object System.Collections.Generic.List[string]
$md.Add('# 严格复测结果（固定轨迹 + 每面重启引擎 + 交替顺序）')
$md.Add('')
$md.Add("生成时间: $((Get-Date).ToString('yyyy-MM-dd HH:mm:ss'))")
$md.Add('')
$md.Add('## 实验协议')
$md.Add('')
$md.Add('| 项目 | 取值 |')
$md.Add('|---|---|')
$md.Add("| 请求序列 | 固定轨迹（JSONL，两面共用同一文件，sha256 记录在下方） |")
$md.Add("| 引擎状态 | 每面开始前重启 llama.cpp 并等 /health 就绪 = $(-not $SkipEngineRestart) |")
$md.Add('| 顺序 | 每轮交替 baseline↔gateway |')
$md.Add('| 缓存 | 每个网关面前清空 L1+L2+亲和目录 |')
$md.Add('| 门控 | 任一面失败>0、未完成>0、速率未达标或派发迟到 P99 超限 → 该轮作废 |')
$md.Add("| 重复请求比例 | $RepeatRatio |")
$md.Add("| 重复集合 | $DatasetSize 条；前缀池 $PrefixPool；System Prompt 重复 $SystemPromptRepeats 段 |")
$md.Add('')
foreach ($agg in $phaseResults) {
    $md.Add("## 相位 $($agg.phase)")
    $md.Add('')
    $md.Add("轨迹 sha256: ``$($agg.trace_sha256)``  计划速率 $($agg.rate) req/s  输出上限 $($agg.max_tokens) Token")
    $md.Add('')
    $md.Add("有效轮次: **$($agg.rounds_valid)/$($agg.rounds_total)**")
    $md.Add('')
    $md.Add('| 轮 | 有效 | 整体 TTFT P99（基线→网关） | 降幅 | 同批请求 P99（基线→网关） | 降幅 | TPOT 均值降幅 | 网关命中 |')
    $md.Add('|---|---|---|---|---|---|---|---|')
    foreach ($r in $agg.rounds) {
        $md.Add(("| {0} | {1} | {2} → {3} ms | {4}% | {5} → {6} ms | {7}% | {8}% | {9} |" -f `
                $r.round, $(if ($r.valid) { '是' } else { '**否**' }),
            (R1 $r.overall.bl_p99), (R1 $r.overall.gw_p99), (R1 $r.overall.p99_reduction_pct),
            (R1 $r.gpu_subset.bl_p99), (R1 $r.gpu_subset.gw_p99), (R1 $r.gpu_subset.p99_reduction_pct),
            (R1 $r.tpot_matched.reduction_pct), $r.gateway.hit))
    }
    $md.Add('')
    $md.Add("**中位数（仅有效轮次）**：整体 P99 降幅 $((R1 $agg.overall_p99_red_median))%；同批请求 P99 降幅 $((R1 $agg.gpu_p99_red_median))%；TPOT 降幅 $((R1 $agg.tpot_reduction_median))%（正数=网关解码更快）。")
    $md.Add('')
    $md.Add("网关在 $($agg.rounds_gateway_faster_overall)/$($agg.rounds_valid) 个有效轮次的整体 P99 上更快；在 $($agg.rounds_gateway_faster_gpu)/$($agg.rounds_valid) 个有效轮次的**同批请求** P99 上更快。")
    $md.Add('')
    $invalid = @($agg.rounds | Where-Object { -not $_.valid })
    if ($invalid.Count -gt 0) {
        $md.Add('被作废的轮次及原因：')
        $md.Add('')
        foreach ($r in $invalid) {
            $md.Add("- 第 $($r.round) 轮: $($r.invalid_reasons -join '；')")
        }
        $md.Add('')
    }
}
$mdPath = Join-Path $Dir 'STRICT_REPORT.md'
Set-Content $mdPath -Value ($md -join "`r`n") -Encoding UTF8

Say "`n########## 完成 ##########" 'Cyan'
Say "结果: $jsonPath"
Say "报告: $mdPath"
Say "日志: $(Join-Path $Dir 'strict_campaign.log')"

if ($RestoreAfter) {
    Say "`n恢复 Mock 环境（网关 $DevConfig / 基线指向 9001,9002）..." 'Yellow'
    Start-Faces
    Say "  已恢复" 'Green'
} else {
    Say "`n注意：网关当前跑 $RealConfig、基线直连 :$LlamaPort。需要恢复 Mock 环境请重跑并加 -RestoreAfter。" 'Yellow'
}
