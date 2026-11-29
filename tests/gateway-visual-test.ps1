# 网关端到端可视化验收。
#
# 目的：一条命令把「网关能不能用、缓存对不对、路由分不分散、观测面全不全」
# 跑成一份可以直接给人看的单页报告。
#
# 为什么不复用 tests/run-all.ps1：
#   run-all 的定位是"跑一遍确认没坏"——它假设服务已在另一个终端起好，
#   结论留在终端滚动的文字里，读者要自己把 8 个套件的输出拼成结论。
#   本脚本解决的是另一个问题：**给别人演示 / 自证**——所以它自己拉起服务、
#   自己收拾现场，并把每条用例的实测值渲染成可视化报告。
#
# 与既有脚本的分工（哪些刻意重叠、哪些刻意不重叠）：
#   smoke-p0.ps1   只验接入层与选点，8 条用例，产物是 json
#   p2-cache.ps1   只验缓存正确性（租户隔离、工具调用、敏感内容等更深用例）
#   p1-routing.ps1 只验慢节点降权，需要中途用 admin 接口改后端参数
#   本脚本          覆盖「接入层 -> 错误契约 -> 缓存 -> 并发合并 -> 路由分布 ->
#                   可观测性」整条链，并对每个面留下可复核的实测值。
#                   不重复 p2 的多租户用例：那需要专门构造多租户配置。
#
# 用法：
#   pwsh -File tests/gateway-visual-test.ps1
#   pwsh -File tests/gateway-visual-test.ps1 -Config config/config.dev.yaml
#   pwsh -File tests/gateway-visual-test.ps1 -Attach -Base http://127.0.0.1:8080
#   pwsh -File tests/gateway-visual-test.ps1 -SkipBuild -Open
#
# 产物（默认写 <repo>/artifacts/gateway-visual-test/<时间戳>/，可用
# MAAS_GATEWAY_ARTIFACTS_ROOT 指向仓库外的绝对路径）：
#   report.html    单页可视化报告（内联 SVG，无外部依赖，可离线打开）
#   report.json    同一批数据的机器可读版本
#   requests.csv   每个受测请求的实测值
#   services/      本次拉起的 mock 与网关的 stdout / stderr
#   compare/       TTFT / TPOT 对照的原始数据（轨迹、每面每轮的 csv 与 summary、
#                  loadgen 日志）。只在跑对照时生成，用 -SkipCompare 时不留空目录。
#
# 退出码：0 = 全部用例通过；1 = 存在失败用例。
# 跳过（SKIP）不算失败，但会在报告里单列，不会被静默吞掉。
#
# 关于默认配置：默认选 config/config.nogate.yaml，不是 config/config.dev.yaml。
# 因为 config.dev.yaml 打开了语义缓存（cache.l3.enabled=true），网关会在监听
# 端口之前探测 Qdrant / embedding / reranker，缺依赖时直接退出；而 nogate.yaml
# 把 l3 关掉，精确缓存、前缀亲和、动态调度全部保持开启，是在任何机器上都能
# 启动、且可测面最宽的一份配置。

#Requires -Version 7.0

[CmdletBinding()]
param(
    # 网关配置。留空则用 <repo>/config/config.nogate.yaml。
    [string]$Config = '',
    # 网关地址。留空则用 http://127.0.0.1:<GatewayPort>。
    [string]$Base = '',
    [string]$ApiKey = 'sk-dev-local-only',
    [string]$Model = 'qwen2.5-14b-instruct',
    [int]$GatewayPort = 8080,
    [int]$MockAPort = 9001,
    [int]$MockBPort = 9002,
    [int]$MockCPort = 9003,
    # 连已经在跑的服务，不自己启停。
    [switch]$Attach,
    # 不重新编译，直接使用 bin/ 下的可执行文件。
    [switch]$SkipBuild,
    # 直连基线代理（bin/baseline.exe）的监听端口。只在跑对照时用到。
    [int]$BaselinePort = 8090,
    # 跳过「直连基线 vs 经过网关」的 TTFT / TPOT 对照（默认约多花 5 分钟）。
    [switch]$SkipCompare,
    # 对照的并发度。提升幅度强烈依赖它 —— 实测并发 12/24/48 对应 TPOT 提升
    # 23%/45%/69%，所以报告里会连同这个数字一起展示，不单给一个百分比。
    [int]$CompareConcurrency = 24,
    # 对照的轨迹长度（每面每轮的请求条数）。
    [int]$CompareRequests = 1200,
    # 对照的轨迹生成速率（每秒请求数），与 -CompareRequests 一起决定轨迹时长。
    [int]$CompareRate = 40,
    # 对照的轮次。逐轮交换两面顺序；至少 3 轮才看得出漂移。
    [int]$CompareRounds = 3,
    # 产物目录名（相对产物根）。留空则按时间戳生成。
    [string]$OutDir = '',
    # 跑完用默认浏览器打开报告。
    [switch]$Open
)

. (Join-Path $PSScriptRoot 'compare-validity.ps1')

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

# 数字格式化固定用不变文化：报告里的数字要能被 diff，不能随系统区域设置变。
[System.Threading.Thread]::CurrentThread.CurrentCulture = [System.Globalization.CultureInfo]::InvariantCulture

# 前置校验失败时的统一出口。
# 用 exit 而不是 throw：本脚本会被双击启动器调用，把 PowerShell 的异常调用栈
# 糊在终端上对看结果的人没有意义，而一句人话 + 非零退出码对人和自动化都有用。
function Stop-WithMessage {
    param([Parameter(Mandatory)][string]$Message)
    Write-Host ""
    Write-Host "[错误] $Message" -ForegroundColor Red
    Write-Host ""
    exit 1
}

# --- 跨设备路径规则（对应 docs/governance/path-and-naming-standard.md）---
# 根目录只从脚本自身位置或已校验的绝对环境变量获得，不依赖当前工作目录。
# 不得写入本机盘符或用户名，换机器/换盘符后行为一致。
$RepoRoot = Split-Path -Parent $PSScriptRoot

if ($env:MAAS_GATEWAY_PROJECT_ROOT) {
    if (-not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_PROJECT_ROOT)) {
        Stop-WithMessage "MAAS_GATEWAY_PROJECT_ROOT 必须是绝对路径: $env:MAAS_GATEWAY_PROJECT_ROOT"
    }
    $RepoRoot = [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_PROJECT_ROOT)
}

if (-not $Config) { $Config = Join-Path $RepoRoot 'config/config.nogate.yaml' }
if (-not $Base) { $Base = "http://127.0.0.1:$GatewayPort" }
$Base = $Base.TrimEnd('/')

$ArtifactsRoot = if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT) {
    if (-not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_ARTIFACTS_ROOT)) {
        Stop-WithMessage "MAAS_GATEWAY_ARTIFACTS_ROOT 必须是绝对路径: $env:MAAS_GATEWAY_ARTIFACTS_ROOT"
    }
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_ARTIFACTS_ROOT)
} else {
    Join-Path $RepoRoot 'artifacts'
}

if (-not $OutDir) { $OutDir = "gateway-visual-test/" + (Get-Date).ToString('yyyyMMdd-HHmmss') }
$OutDir = [System.IO.Path]::GetFullPath((Join-Path $ArtifactsRoot $OutDir))
$SvcDir = Join-Path $OutDir 'services'
# 对照的中间产物（轨迹、每面的 CSV / summary.json / 日志）。按需创建，
# 没跑对照时不留空目录。
$CmpDir = Join-Path $OutDir 'compare'
New-Item -ItemType Directory -Force -Path $OutDir, $SvcDir | Out-Null

$RunNonce = [System.Guid]::NewGuid().ToString('N').Substring(0, 8)

# ============================================================================
# 结果记录
# ============================================================================

$script:Cases = [System.Collections.Generic.List[object]]::new()
$script:Measures = [System.Collections.Generic.List[object]]::new()
$script:Notes = [System.Collections.Generic.List[string]]::new()
# 直连 vs 网关的对照结果。$null 表示本次没跑（被 -SkipCompare 跳过、
# 或直连端口不可用）；它是信息性面板，不参与 PASS/FAIL 判定。
$script:Compare = $null

function Add-Case {
    param(
        [string]$Id,
        [string]$Group,
        [string]$Name,
        [ValidateSet('PASS', 'FAIL', 'SKIP')][string]$Result,
        [string]$Expected = '',
        [string]$Actual = '',
        [double]$Ms = -1
    )
    $script:Cases.Add([pscustomobject]@{
            id = $Id; group = $Group; name = $Name; result = $Result
            expected = $Expected; actual = $Actual; ms = $Ms
        })
    $color = switch ($Result) { 'PASS' { 'Green' } 'FAIL' { 'Red' } default { 'Yellow' } }
    Write-Host ("  [{0}] {1,-4} {2}" -f $Result, $Id, $Name) -ForegroundColor $color
    if ($Result -ne 'PASS') {
        if ($Expected) { Write-Host "         期望: $Expected" -ForegroundColor DarkGray }
        if ($Actual) { Write-Host "         实测: $Actual" -ForegroundColor DarkGray }
    }
}

function Assert-Case {
    param(
        [string]$Id, [string]$Group, [string]$Name, [bool]$Ok,
        [string]$Expected = '', [string]$Actual = '', [double]$Ms = -1
    )
    Add-Case -Id $Id -Group $Group -Name $Name -Result $(if ($Ok) { 'PASS' } else { 'FAIL' }) `
        -Expected $Expected -Actual $Actual -Ms $Ms
}

function Add-Note { param([string]$Text) $script:Notes.Add($Text) }

function Add-Measure {
    param([string]$Label, [string]$Kind, [int]$Status, [string]$Cache, [string]$Backend,
        [double]$TtftMs, [double]$TotalMs, [int]$Chunks)
    $script:Measures.Add([pscustomobject]@{
            label = $Label; kind = $Kind; status = $Status; cache = $Cache; backend = $Backend
            ttft_ms = [Math]::Round($TtftMs, 1); total_ms = [Math]::Round($TotalMs, 1); chunks = $Chunks
        })
}

# StrictMode 下访问不存在的属性会直接抛异常。错误体是外部输入，形状不由我们保证，
# 因此所有跨层取值都走这个安全访问器。
function Get-Prop {
    param($Obj, [string]$Path)
    # 路径段支持 name[n] 形式的下标，例如 choices[0].message.content。
    # 缺了下标支持就只能拿到 choices 数组本身，取内容会静默得到空串。
    $cur = $Obj
    foreach ($seg in $Path.Split('.')) {
        if ($null -eq $cur) { return $null }
        $idx = -1
        $name = $seg
        $m = [regex]::Match($seg, '^([^\[]+)\[(\d+)\]$')
        if ($m.Success) {
            $name = $m.Groups[1].Value
            $idx = [int]$m.Groups[2].Value
        }
        if ($name) {
            if ($cur -is [System.Collections.IDictionary]) {
                if (-not $cur.Contains($name)) { return $null }
                $cur = $cur[$name]
            } else {
                $names = @($cur.PSObject.Properties.Name)
                if ($names -notcontains $name) { return $null }
                $cur = $cur.$name
            }
        }
        if ($idx -ge 0) {
            $arr = @($cur)
            if ($idx -ge $arr.Count) { return $null }
            $cur = $arr[$idx]
        }
    }
    return $cur
}

# ============================================================================
# HTTP 帮助函数
# ============================================================================

function Get-HeaderValue {
    param($Headers, [string]$Name)
    if ($null -eq $Headers) { return $null }
    $v = $Headers[$Name]
    if ($null -eq $v) { return $null }
    if ($v -is [array]) { return [string]$v[0] }
    return [string]$v
}

# -SkipHttpErrorCheck 是 PowerShell 7 的能力：4xx/5xx 也返回响应对象而不是抛异常。
# 本脚本有近半用例断言非 2xx 的状态码与错误体，用 try/catch 会把每条写成两遍。
function Invoke-Gw {
    param(
        [string]$Method, [string]$Path, $Body = $null,
        [hashtable]$Headers = $null, [int]$TimeoutSec = 60
    )
    $p = @{ Uri = "$Base$Path"; Method = $Method; SkipHttpErrorCheck = $true; TimeoutSec = $TimeoutSec }
    if ($null -ne $Body) {
        $p.ContentType = 'application/json'
        $p.Body = if ($Body -is [string]) { $Body } else { $Body | ConvertTo-Json -Depth 12 -Compress }
    }
    if ($Headers) { $p.Headers = $Headers }
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $resp = Invoke-WebRequest @p
    $sw.Stop()
    [pscustomobject]@{
        status = [int]$resp.StatusCode; body = [string]$resp.Content
        headers = $resp.Headers; ms = $sw.Elapsed.TotalMilliseconds
    }
}

function Convert-ToJsonOrNull {
    param([string]$Text)
    if (-not $Text) { return $null }
    try { return $Text | ConvertFrom-Json } catch { return $null }
}

# 读访问道日志。stdout 重定向到文件是有缓冲的，调用方在请求刚返回时读可能拿到
# 尚未落盘的最后一行，所以读之前留一点时间。
function Read-AccessLog {
    param([string]$Path)
    $rows = @()
    if (-not (Test-Path -LiteralPath $Path)) { return $rows }
    Start-Sleep -Milliseconds 300
    foreach ($line in (Get-Content -LiteralPath $Path)) {
        if (-not $line.StartsWith('{')) { continue }
        $o = Convert-ToJsonOrNull $line
        if ($null -eq $o) { continue }
        if ((Get-Prop $o 'path') -eq '/v1/chat/completions') { $rows += $o }
    }
    return $rows
}

function New-ChatBody {
    param([string]$Prompt, [int]$MaxTokens = 48, [double]$Temperature = 0, [string]$System = '')
    $msgs = [System.Collections.Generic.List[object]]::new()
    if ($System) { $msgs.Add(@{ role = 'system'; content = $System }) }
    $msgs.Add(@{ role = 'user'; content = $Prompt })
    return @{
        model = $Model; messages = $msgs.ToArray()
        temperature = $Temperature; max_tokens = $MaxTokens
    }
}

# 流式请求必须用 ResponseHeadersRead：默认的 ResponseContentRead 会把整个响应体
# 缓冲完再返回，测出来的"TTFT"其实是总时长，用例 F4 会永远通过而毫无意义。
#
# 这里按 URL 参数化而不是写死 $Base：直连对照要打的是 mock 后端自己的
# /v1/chat/completions，和经过网关的那条路径必须走同一段解析代码，
# 否则两面的 TTFT/TPOT 口径会悄悄分叉。
function Invoke-StreamUrl {
    param([string]$Url, [hashtable]$Body, [hashtable]$Headers = $null, [int]$TimeoutSec = 60)
    $json = $Body | ConvertTo-Json -Depth 12 -Compress
    $client = [System.Net.Http.HttpClient]::new([System.Net.Http.SocketsHttpHandler]::new())
    $client.Timeout = [TimeSpan]::FromSeconds($TimeoutSec)
    $req = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Post, $Url)
    if ($Headers) { foreach ($k in $Headers.Keys) { $req.Headers.Add($k, [string]$Headers[$k]) } }
    $req.Content = [System.Net.Http.StringContent]::new($json, [System.Text.Encoding]::UTF8, 'application/json')

    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $firstFrameMs = -1.0
    $firstContentMs = -1.0
    $lastContentMs = -1.0
    $contentFrames = 0
    $roleNullFrame = $false
    $sawDone = $false
    $content = [System.Text.StringBuilder]::new()
    $chunks = 0
    $status = 0
    $ctype = ''
    $respHeaders = @{}

    try {
        $resp = $client.SendAsync($req, [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).GetAwaiter().GetResult()
        $status = [int]$resp.StatusCode
        $ctype = [string]$resp.Content.Headers.ContentType
        foreach ($h in $resp.Headers) { $respHeaders[$h.Key] = ($h.Value -join ',') }
        foreach ($h in $resp.Content.Headers) { $respHeaders[$h.Key] = ($h.Value -join ',') }

        $stream = $resp.Content.ReadAsStreamAsync().GetAwaiter().GetResult()
        $sr = [System.IO.StreamReader]::new($stream)
        while ($null -ne ($line = $sr.ReadLine())) {
            if (-not $line.StartsWith('data: ')) { continue }
            $payload = $line.Substring(6)
            if ($firstFrameMs -lt 0) { $firstFrameMs = $sw.Elapsed.TotalMilliseconds }
            if ($payload -eq '[DONE]') { $sawDone = $true; break }
            $chunks++
            $obj = Convert-ToJsonOrNull $payload
            if ($null -eq $obj) { continue }
            $choices = Get-Prop $obj 'choices'
            if (-not $choices -or @($choices).Count -eq 0) { continue }
            $d = Get-Prop $choices[0] 'delta'
            if ($null -eq $d) { continue }
            $c = Get-Prop $d 'content'
            if ($null -eq $c) {
                # 首帧只带 role、content 为 null。它不是"首个 token"：
                # 若把它算进 TTFT，客户端测出的值会系统性大于服务端记录的 ttft_ms。
                $roleNullFrame = $true
                continue
            }
            if ($firstContentMs -lt 0) { $firstContentMs = $sw.Elapsed.TotalMilliseconds }
            $lastContentMs = $sw.Elapsed.TotalMilliseconds
            $contentFrames++
            [void]$content.Append([string]$c)
        }
        $sr.Close(); $stream.Close(); $resp.Dispose()
    } finally {
        $client.Dispose()
    }
    $sw.Stop()

    [pscustomobject]@{
        status = $status; contentType = $ctype; headers = $respHeaders
        firstFrameMs = $firstFrameMs
        ttftMs = $(if ($firstContentMs -ge 0) { $firstContentMs } else { $firstFrameMs })
        roleNullFrame = $roleNullFrame; sawDone = $sawDone; chunks = $chunks
        content = $content.ToString(); totalMs = $sw.Elapsed.TotalMilliseconds
        # 客户端 TPOT：(末个 content 帧 − 首个 content 帧) / (content 帧数 − 1)。
        # 与 tools/loadgen 的 TPOT 定义同源；帧数不足 2 时返回 -1 表示不可测
        # （缓存回放只有单帧，它本来就没有解码过程，不该混进 TPOT 统计）。
        lastContentMs = $lastContentMs
        contentFrames = $contentFrames
        tpotMs = $(if ($contentFrames -ge 2 -and $lastContentMs -gt $firstContentMs) {
                ($lastContentMs - $firstContentMs) / ($contentFrames - 1)
            } else { -1.0 })
    }
}

# 经过网关的流式请求：注入业务 Key 后转调 Invoke-StreamUrl。
# 保留这个名字是因为正文里 F 组等大量调用点都用它。
function Invoke-GwStream {
    param([hashtable]$Body, [hashtable]$Headers = $null, [int]$TimeoutSec = 60)
    $h = @{ Authorization = "Bearer $ApiKey" }
    if ($Headers) { foreach ($k in $Headers.Keys) { $h[$k] = $Headers[$k] } }
    return Invoke-StreamUrl -Url "$Base/v1/chat/completions" -Body $Body -Headers $h -TimeoutSec $TimeoutSec
}

# ============================================================================
# 服务生命周期
# ============================================================================

$script:Procs = [System.Collections.Generic.List[object]]::new()
$script:Started = $false

# 注意：参数绝不能叫 $Args —— PowerShell 的自动变量会静默把它吞成空数组，
# 子进程会以全默认参数启动（表现为"改了端口却不生效"，且没有任何报错）。
function Start-Svc {
    param([string]$Exe, [string[]]$ArgList, [string]$Tag)
    $o = Join-Path $SvcDir "$Tag.out.log"
    $e = Join-Path $SvcDir "$Tag.err.log"
    $p = Start-Process -FilePath $Exe -ArgumentList $ArgList -PassThru -NoNewWindow `
        -RedirectStandardOutput $o -RedirectStandardError $e
    $script:Procs.Add([pscustomobject]@{ tag = $Tag; proc = $p; out = $o; err = $e })
}

function Test-PortListening {
    param([int]$Port)
    $c = Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue
    return ($null -ne $c -and @($c).Count -gt 0)
}

function Get-PortHolder {
    # 返回占用该端口的进程描述；端口空闲时返回 $null。
    #
    # 为什么需要它：Wait-Port 只能回答"端口有没有人在听"，回答不了"听的是不是我刚
    # 起的那个"。2026-09-28 那一轮就吃过这个亏——上一次实验遗留的 gateway 还占着
    # 8080（用的是另一份配置），Start-Svc 绑定失败，但 Wait-Port 立刻返回成功，
    # 于是整轮 50 条用例测的是别人起的服务。报告一切正常，只有十七条失败用例的
    # 失败模式（缓存全 DISABLED）在暗示配置不对。启动前查清端口归谁，比事后从
    # 失败模式反推便宜得多。
    param([int]$Port)
    $conn = Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue
    if (-not $conn) { return $null }
    $procId = [int](@($conn)[0].OwningProcess)
    $name = 'unknown'
    $cmd = ''
    try {
        $p = Get-Process -Id $procId -ErrorAction SilentlyContinue
        if ($p) { $name = $p.ProcessName }
        $ci = Get-CimInstance Win32_Process -Filter "ProcessId=$procId" -ErrorAction SilentlyContinue
        if ($ci) { $cmd = [string]$ci.CommandLine }
    } catch { }
    return [pscustomobject]@{ Port = $Port; Pid = $procId; Name = $name; CommandLine = $cmd }
}

function Wait-Port {
    param([int]$Port, [int]$Seconds = 25)
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        if (Test-PortListening $Port) { return $true }
        Start-Sleep -Milliseconds 150
    }
    return $false
}

function Show-LogTail {
    param([string]$Path, [int]$Lines = 20)
    if (Test-Path -LiteralPath $Path) {
        Write-Host "--- $Path" -ForegroundColor DarkGray
        Get-Content -LiteralPath $Path -Tail $Lines | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
    }
}

function Stop-AllServices {
    foreach ($entry in $script:Procs) {
        $p = $entry.proc
        if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
    }
    # 端口释放需要时间。不等的话脚本二次运行会在 Wait-Port 上立刻通过，
    # 却连到上一轮尚未退干净的进程上。
    Start-Sleep -Milliseconds 600
}

# ============================================================================
# 直连基线 vs 经过网关：TTFT / TPOT 对照（真实并发压测）
# ============================================================================
#
# 为什么需要这一节：报告的延迟瀑布图只反映"经过网关"这一端，而"网关到底
# 带来了多少提升"必须有一个直连基线才算得出来。
#
# 为什么不用"逐条串行发请求"的轻量对照（本脚本 2026-09-28 之前的做法）：
# 实测把样本从 32 条加到 96 条、轮次从 2 加到 3，TPOT 提升仍在 4.9% ~ 22.8%
# 之间乱跳，TTFT P90 甚至从 130.6 ms 跳到 276.1 ms（同一份代码、同一条序列）。
# 根因是串行请求的在途数恒为 1，永远越不过 mock 后端的性能拐点
# （inflight > 6 才开始退化），于是两面的 TPOT 都停在"空载值"上，剩下的差异
# 只有"这条请求落在快副本还是慢副本"，纯粹是抽样噪声 —— 曲线画得再好看，
# 量的也不是网关的调度能力。
# 只有真实并发能把后端推过拐点，让路由决策产生可测量的差别。实测
# （mock-a 120ms/8ms、mock-b 260ms/14ms，同一份 1200 条轨迹、同一份配置）：
#   并发 12 → TTFT P99 ↓23.1%   TPOT 均值 ↓23.1%
#   并发 24 → TTFT P99 ↓37.1%   TPOT 均值 ↓45.0%
#   并发 48 → TTFT P99 ↓79.7%   TPOT 均值 ↓68.8%
# 提升幅度随负载上升而变大，这是真实性质（网关把请求挡在后端拐点之外，
# 直连面只能排队看着基线从 294 ms 一路涨到 1451 ms），所以本节的数字必须
# 连同"并发度"一起读，报告里也把并发度写进了标题下方。
#
# 对照设计：
#   * 直连面 = bin\baseline.exe，按 tools\baseline 的定义在配置的多个后端之间
#     轮询转发（"朴素直连代理"口径）。不直连单个实例，否则基线会被 260ms 的
#     mock-b 拖成不公平的靶子。
#   * 两面回放同一条轨迹：loadgen -trace-out 生成一次，两面用 -trace 回放。
#     轨迹里 50% 重复，与题面负载同构，也正是精确缓存的收益来源。
#   * 每轮进入网关面前清空精确缓存，两面都从冷态开始。
#   * 逐轮交换两面顺序，抵消"谁先跑谁占便宜"。
#   * 统计口径 = 赛题的 TTFT P99 与 TPOT 均值。单轮的 P99 直接读 loadgen 自报的
#     <label>_summary.json；跨轮池化走 Read-LoadgenSamples + Get-Quantile，
#     已验证按 warmup=false 过滤后自算的 P99/均值与 loadgen 自报逐位相同
#     （294.53 / 9.468）—— 两处口径若分叉，池化数就不可信。
#
# 本节数字不是决赛计分结果：并发度、轨迹长度、后端参数都与正式跑测不同。
# 正式数字见交付材料，两处刻意不互相引用。

# 分位数：与 tools/loadgen 用同一套线性插值（rank = p·(n−1)）。
# 不自己另发明一种算法，否则同一批样本在报告里和在压测里会算出不同的 P50。
function Get-Quantile {
    param([double[]]$Values, [double]$P)
    if ($null -eq $Values -or @($Values).Count -eq 0) { return [double]::NaN }
    $sorted = @($Values | Sort-Object)
    if ($sorted.Count -eq 1) { return [double]$sorted[0] }
    $rank = $P * ($sorted.Count - 1)
    $lo = [int][Math]::Floor($rank)
    $hi = [int][Math]::Ceiling($rank)
    if ($lo -eq $hi) { return [double]$sorted[$lo] }
    return [double]$sorted[$lo] + ($rank - $lo) * ([double]$sorted[$hi] - [double]$sorted[$lo])
}

# 读 loadgen 写出的 CSV，取出真正参与统计的样本。
#
# 必须丢掉 warmup 行：loadgen 默认带热身段，那些行不在它自己的统计里。
# 这不是洁癖 —— 拿全部行去算，1200 条请求的跑测会得到 ttft_p99 = 456.76 ms，
# 而 loadgen 自报 294.53 ms；池化出来的提升整个偏掉，还会与单轮数自相矛盾。
# 按 warmup=false 过滤后自算，与 loadgen 自报逐位相同（294.53 / 9.468）。
function Read-LoadgenSamples {
    param([string]$CsvPath)
    $ttft = [System.Collections.Generic.List[double]]::new()
    $tpot = [System.Collections.Generic.List[double]]::new()
    $backends = @{}
    $rows = 0; $hit = 0; $miss = 0; $failed = 0; $incomplete = 0; $dispatchLag = [System.Collections.Generic.List[double]]::new()
    foreach ($r in (Import-Csv -LiteralPath $CsvPath)) {
        if ($r.warmup -eq 'true') { continue }
        if (-not [string]::IsNullOrEmpty($r.error) -or $r.status_code -ne '200') { $failed++; continue }
        if ([int]$r.completion_tokens -le 0 -or $r.in_flight -eq 'true' -or [double]$r.total_ms -le 0) { $incomplete++; continue }
        $rows++
        $ttft.Add([double]$r.ttft_ms)
        if ($r.dispatch_lag_ms -ne '') { $dispatchLag.Add([double]$r.dispatch_lag_ms) }
        # tpot_ms 为 0 的是缓存回放：整段只有一个帧，本来就没有解码过程，
        # 让它进 TPOT 统计等于用"没解码"去拉低解码间隔。
        $t = [double]$r.tpot_ms
        if ($t -gt 0) { $tpot.Add($t) }
        $cs = [string]$r.cache_status
        if ($cs -eq 'HIT') { $hit++ } elseif ($cs -eq 'MISS') { $miss++ }
        # 落点：命中缓存的不经过后端，单独记一格；否则"后端分布"会被缓存命中淹没，
        # 而这张表正是 TPOT 幅度唯一的解释变量。
        # 两面的 X-Backend-Id 口径不同：经过网关时回填的是节点名（mock-a），直连面
        # 经过 bin/baseline.exe 轮询时回填的是上游 URL（127.0.0.1:9001）。直接列出来
        # 读者会以为直连面打到了另外两台机器，所以在这里归一成节点名。
        $b = [string]$r.backend_id
        if ([string]::IsNullOrEmpty($b)) {
            $b = $cs
        } elseif ($b -match ":$MockAPort`$") {
            $b = 'mock-a'
        } elseif ($b -match ":$MockBPort`$") {
            $b = 'mock-b'
        }
        $backends[$b] = ([int]$backends[$b]) + 1
    }
    return [pscustomobject]@{
        ttft     = $ttft.ToArray()
        tpot     = $tpot.ToArray()
        rows     = $rows
        hit      = $hit
        miss     = $miss
        failed   = $failed
        incomplete = $incomplete
        dispatch_lag_p95 = $(if ($dispatchLag.Count -gt 0) { Get-Quantile $dispatchLag.ToArray() 0.95 } else { [double]::NaN })
        backends = $backends
    }
}

# 直连基线代理的可执行文件。仓库 bin/ 只发布 gateway / loadgen / mock-backend
# 三个（打包脚本会把其余的剪掉），baseline.exe 要现场编译。
# 编不出来（这台机器没装 Go）不算失败：返回 $null，调用方如实跳过对照。
function Resolve-BaselineExe {
    $exe = Join-Path $RepoRoot 'bin/baseline.exe'
    if (Test-Path -LiteralPath $exe) { return $exe }
    $goBin = $null
    if ($env:MAAS_GATEWAY_GO_BIN -and (Test-Path -LiteralPath $env:MAAS_GATEWAY_GO_BIN)) {
        $goBin = $env:MAAS_GATEWAY_GO_BIN
    } else {
        $goCmd = Get-Command go -ErrorAction SilentlyContinue
        if ($goCmd) { $goBin = $goCmd.Source }
    }
    if (-not $goBin) { return $null }
    Push-Location $RepoRoot
    try {
        & $goBin build -o $exe ./tools/baseline *> (Join-Path $CmpDir 'baseline-build.log')
        $code = $LASTEXITCODE
    } catch { $code = -1 }
    finally { Pop-Location }
    if ($code -ne 0 -or -not (Test-Path -LiteralPath $exe)) { return $null }
    return $exe
}

# 把一份轨迹回放给一个 URL。返回 loadgen 自报的 summary 对象与它写出的 CSV 路径。
function Invoke-LoadgenFace {
    param([string]$Url, [string]$Label, [string]$TracePath, [int]$Concurrency)
    $lg = Join-Path $RepoRoot 'bin/loadgen.exe'
    if (-not (Test-Path -LiteralPath $lg)) { return $null }
    $csv = Join-Path $CmpDir "$Label.csv"
    $log = Join-Path $CmpDir "$Label.log"
    # 变量名刻意不叫 $Args：它是 PowerShell 的自动变量，绑定会静默失败，
    # 子进程会带着全默认参数启动（这个坑本脚本在起 mock 时踩过一次）。
    $lgArgs = @(
        '-trace', $TracePath, '-url', $Url, '-key', $ApiKey, '-model', $Model,
        '-concurrency', "$Concurrency", '-tenant', 'visual-test',
        '-label', $Label, '-csv', $csv, '-out-dir', $CmpDir, '-quiet'
    )
    # 所有流都重定向到日志：loadgen 会在 stderr 上打进度，而本脚本的
    # $ErrorActionPreference='Stop' 会把原生命令的 stderr 升级成终止错误。
    try {
        & $lg @lgArgs *> $log
        $code = $LASTEXITCODE
    } catch { $code = -1 }
    if ($code -ne 0) { return $null }
    $jf = Join-Path $CmpDir "$Label`_summary.json"
    if (-not (Test-Path -LiteralPath $jf)) { return $null }
    return [pscustomobject]@{
        summary = (Get-Content -LiteralPath $jf -Raw | ConvertFrom-Json)
        csv     = $csv
        log     = $log
    }
}

function Invoke-BaselineCompare {
    param([int]$Concurrency = 24, [int]$Requests = 1200, [int]$Rate = 40, [int]$Rounds = 3)

    if (-not (Test-Path -LiteralPath $CmpDir)) { New-Item -ItemType Directory -Force -Path $CmpDir | Out-Null }

    # 直连基线代理：按 tools/baseline 的定义在多个后端之间轮询转发。
    $baseExe = Resolve-BaselineExe
    if (-not $baseExe) {
        return [pscustomobject]@{
            ok     = $false
            reason = '直连基线不可用：bin\baseline.exe 不存在，也没找到 Go 工具链现场编译（需要 build ./tools/baseline）。'
        }
    }
    $lgExe = Join-Path $RepoRoot 'bin/loadgen.exe'
    if (-not (Test-Path -LiteralPath $lgExe)) {
        return [pscustomobject]@{ ok = $false; reason = "直连基线不可用：找不到压测客户端 $lgExe。" }
    }

    # 生成一份轨迹，两面回放同一份。要的是"同一批请求分别走两条路"，
    # 而不是"两次独立采样"—— 后者会把两面的负载差异直接混进提升里。
    $trace = Join-Path $CmpDir 'trace.jsonl'
    $genLog = Join-Path $CmpDir 'tracegen.log'
    Write-Host "`n[对照] 生成轨迹（$Requests 条 · ${Rate}rps）" -ForegroundColor Cyan
    $genArgs = @(
        '-url', $Base, '-key', $ApiKey, '-model', $Model,
        '-trace-out', $trace, '-trace-count', "$Requests", '-rps', "$Rate",
        '-duration', '30s', '-repeat-ratio', '0.5', '-dataset-size', '200',
        '-max-tokens', '48', '-tenant', 'visual-test', '-quiet'
    )
    try { & $lgExe @genArgs *> $genLog; $genCode = $LASTEXITCODE }
    catch { $genCode = -1 }
    if ($genCode -ne 0 -or -not (Test-Path -LiteralPath $trace)) {
        return [pscustomobject]@{
            ok     = $false
            reason = "直连基线不可用：轨迹生成失败（loadgen -trace-out exit $genCode，见 compare\tracegen.log）。"
        }
    }

    $baseUrl = "http://127.0.0.1:$BaselinePort"
    Start-Svc -Exe $baseExe -Tag 'baseline' -ArgList @(
        '-addr', "127.0.0.1:$BaselinePort",
        '-backends', "http://127.0.0.1:$MockAPort,http://127.0.0.1:$MockBPort"
    )
    if (-not (Wait-Port -Port $BaselinePort -Seconds 15)) {
        return [pscustomobject]@{
            ok     = $false
            reason = "直连基线不可用：$baseUrl 没起来（见 services\baseline.*.log）。"
        }
    }

    $rows = [System.Collections.Generic.List[object]]::new()
    $backs = @{ direct = @{}; gateway = @{} }
    foreach ($round in 1..$Rounds) {
        # 逐轮交换两面顺序，抵消"谁先跑谁占便宜"（缓存、后端前缀缓存、机器温度）。
        $order = if ($round % 2 -eq 1) { @('direct', 'gateway') } else { @('gateway', 'direct') }
        foreach ($face in $order) {
            $label = if ($face -eq 'direct') { "r${round}-direct" } else { "r${round}-gateway" }
            $url = if ($face -eq 'direct') { $baseUrl } else { $Base }
            if ($face -eq 'gateway') {
                # 清空精确缓存：两面都从冷态开始，否则后面的网关面会白捡前面
                # 留下的命中，提升会被算高。
                Invoke-Gw POST '/debug/cache?action=reset' $null $Auth | Out-Null
            }
            $faceName = if ($face -eq 'direct') { '直连基线' } else { '经过网关' }
            Write-Host ("    [对照] 第 {0}/{1} 轮 · {2} · 并发 {3} · {4} 条" -f $round, $Rounds, $faceName, $Concurrency, $Requests) -ForegroundColor DarkGray
            $run = Invoke-LoadgenFace -Url $url -Label $label -TracePath $trace -Concurrency $Concurrency
            if ($null -eq $run) {
                $rows.Add([pscustomobject]@{ round = $round; face = $face; ok = $false })
                continue
            }
            $s = Read-LoadgenSamples -CsvPath $run.csv
            $sum = $run.summary
            $rows.Add([pscustomobject]@{
                round     = $round
                face      = $face
                ok        = $true
                n         = $s.rows
                failed    = $s.failed
                incomplete = $s.incomplete
                dispatch_lag_p95 = [double]$sum.trace.dispatch_lag_p95
                hit       = $s.hit
                miss      = $s.miss
                ttft_p99  = [double]$sum.ttft_ms.p99
                tpot_mean = [double]$sum.tpot_ms.mean
                qps       = [double]$sum.qps
                lag_p95   = [double]$sum.trace.dispatch_lag_p95
                backends  = $s.backends
                ttft      = $s.ttft
                tpot      = $s.tpot
            })
            foreach ($k in $s.backends.Keys) {
                $backs[$face][$k] = ([int]$backs[$face][$k]) + [int]$s.backends[$k]
            }
        }
    }

    $okRows = @($rows | Where-Object { $_.ok })
    $validity = Test-CompareRoundSet -Rows $rows.ToArray() -Rounds $Rounds -Requests $Requests
    if (-not $validity.valid -or $rows.Count -ne (2 * $Rounds)) {
        return [pscustomobject]@{
            ok = $false
            reason = "比较无效：每个 face/round 必须恰好有 $Requests 个成功样本、零失败，且 dispatch-lag P95 ≤ 100ms；missing=$($validity.missing -join ','); invalid=$($validity.invalid -join ';')。原始 CSV/log 保留在 compare\\ 下。"
            rounds_detail = @($rows)
        }
    }
    if ($okRows.Count -eq 0) {
        return [pscustomobject]@{ ok = $false; reason = '直连基线不可用：压测没有产出可用样本（见 compare\ 下的日志）。' }
    }

    $dTtft = [System.Collections.Generic.List[double]]::new()
    $dTpot = [System.Collections.Generic.List[double]]::new()
    $gTtft = [System.Collections.Generic.List[double]]::new()
    $gTpot = [System.Collections.Generic.List[double]]::new()
    # 注意：这里刻意不用 `$t = if (...) { $dTtft } else { $gTtft }`。
    # if 语句的输出会过一遍管道，集合会被展开：空列表变成 $null（随后 .Add 抛
    # "不能对值为 Null 的表达式调用方法"），非空列表变成 Object[]（.Add 不存在）。
    foreach ($r in $okRows) {
        foreach ($v in $r.ttft) {
            if ($r.face -eq 'direct') { $dTtft.Add($v) } else { $gTtft.Add($v) }
        }
        foreach ($v in $r.tpot) {
            if ($r.face -eq 'direct') { $dTpot.Add($v) } else { $gTpot.Add($v) }
        }
    }
    $dta = $dTtft.ToArray(); $dpa = $dTpot.ToArray()
    $gta = $gTtft.ToArray(); $gpa = $gTpot.ToArray()
    if ($dta.Count -eq 0 -or $gta.Count -eq 0) {
        return [pscustomobject]@{ ok = $false; reason = '直连基线不可用：两面样本不齐（见 compare\ 下的日志）。' }
    }

    # 赛题口径：TTFT 看 P99、TPOT 看均值。不用中位数 —— 直连面的 TTFT 是
    # "120ms 快副本 / 260ms 慢副本"两档各半的混合分布，中位数正落在分界上，
    # 副本配比稍变就整片翻面（实测同一份代码跑出过 203 ms 和 292 ms 两个中位数）。
    $dP99 = Get-Quantile $dta 0.99
    $gP99 = Get-Quantile $gta 0.99
    $dMean = ($dta | Measure-Object -Average).Average
    $gMean = ($gta | Measure-Object -Average).Average
    $dTpotMean = if ($dpa.Count -gt 0) { ($dpa | Measure-Object -Average).Average } else { [double]::NaN }
    $gTpotMean = if ($gpa.Count -gt 0) { ($gpa | Measure-Object -Average).Average } else { [double]::NaN }
    # 提升 = 相对直连基线下降的百分比。负数表示比直连更慢（劣化），如实显示。
    $ttftDrop = if ($dP99 -gt 0) { (1.0 - $gP99 / $dP99) * 100.0 } else { [double]::NaN }
    $tpotDrop = if ($dTpotMean -gt 0) { (1.0 - $gTpotMean / $dTpotMean) * 100.0 } else { [double]::NaN }

    # 逐轮提升：TTFT 各轮几乎一样，TPOT 会随"较慢副本恰好分到几条"晃动。
    # 两个都列出来，读者自己就能看出哪个数可以当结论、哪个只能当参考。
    $roundPct = [System.Collections.Generic.List[object]]::new()
    foreach ($rd in 1..$Rounds) {
        $dr = @($okRows | Where-Object { $_.round -eq $rd -and $_.face -eq 'direct' })
        $gr = @($okRows | Where-Object { $_.round -eq $rd -and $_.face -eq 'gateway' })
        if ($dr.Count -eq 0 -or $gr.Count -eq 0) { continue }
        $roundPct.Add([pscustomobject]@{
            round         = $rd
            ttft_drop_pct = $(if ($dr[0].ttft_p99 -gt 0) { (1.0 - $gr[0].ttft_p99 / $dr[0].ttft_p99) * 100.0 } else { [double]::NaN })
            tpot_drop_pct = $(if ($dr[0].tpot_mean -gt 0) { (1.0 - $gr[0].tpot_mean / $dr[0].tpot_mean) * 100.0 } else { [double]::NaN })
            gw_fast       = [int]$gr[0].backends['mock-a']
            gw_slow       = [int]$gr[0].backends['mock-b']
            gw_hit        = [int]$gr[0].hit
        })
    }

    return [pscustomobject]@{
        ok            = $true
        reason        = ''
        mode          = 'loadgen'
        concurrency   = $Concurrency
        requests      = $Requests
        rate          = $Rate
        rounds        = $Rounds
        ttft_drop_pct = $ttftDrop
        tpot_drop_pct = $tpotDrop
        direct        = [pscustomobject]@{
            ttft_p99 = $dP99; ttft_mean = $dMean; tpot_mean = $dTpotMean
            n = $dta.Count; tpot_n = $dpa.Count; backends = $backs['direct']
        }
        gateway       = [pscustomobject]@{
            ttft_p99 = $gP99; ttft_mean = $gMean; tpot_mean = $gTpotMean
            n = $gta.Count; tpot_n = $gpa.Count; backends = $backs['gateway']
        }
        rounds_detail = @($rows | ForEach-Object {
                [pscustomobject]@{
                    round = $_.round; face = $_.face; ok = $_.ok
                    n = $(if ($_.ok) { $_.n } else { 0 })
                    failed = $(if ($_.ok) { $_.failed } else { 0 })
                    hit = $(if ($_.ok) { $_.hit } else { 0 })
                    ttft_p99 = $(if ($_.ok) { $_.ttft_p99 } else { [double]::NaN })
                    tpot_mean = $(if ($_.ok) { $_.tpot_mean } else { [double]::NaN })
                    qps = $(if ($_.ok) { $_.qps } else { [double]::NaN })
                    dispatch_lag_p95 = $(if ($_.ok) { $_.dispatch_lag_p95 } else { [double]::NaN })
                }
            })
        rounds_pct    = @($roundPct)
    }
}

# ============================================================================
# 启动
# ============================================================================

Write-Host "`n=== 网关端到端可视化验收 ===" -ForegroundColor Cyan
Write-Host "  仓库    $RepoRoot"
Write-Host "  配置    $Config"
Write-Host "  网关    $Base"
Write-Host "  产物    $OutDir"
Write-Host ""

if (-not (Test-Path -LiteralPath $Config)) { Stop-WithMessage "配置文件不存在: $Config" }
$ConfigSha = (Get-FileHash -LiteralPath $Config -Algorithm SHA256).Hash.ToLowerInvariant()
$ConfigText = Get-Content -LiteralPath $Config -Raw
$ConfigBaseName = Split-Path -Leaf $Config

# 能力探测：配置决定某些用例"应该"看到什么。探测结果必须来自配置文件本身，
# 而不是写死在断言里，否则换一份配置跑就会得到一堆假失败。
$HasAdminKeys = [bool]([regex]::IsMatch($ConfigText, '(?m)^\s{2}admin_api_keys:\s*$'))
$AllowAdminWithApiKey = [bool]([regex]::IsMatch($ConfigText, '(?m)^\s{2}allow_admin_with_api_key:\s*true'))
$L3Enabled = $false
$l3m = [regex]::Match($ConfigText, '(?m)^\s{2}l3:\s*$')
if ($l3m.Success) {
    $seg = $ConfigText.Substring($l3m.Index, [Math]::Min(800, $ConfigText.Length - $l3m.Index))
    $L3Enabled = [bool]([regex]::IsMatch($seg, '(?m)^\s{4}enabled:\s*true'))
}
$AdminExpected = if ($HasAdminKeys -or $AllowAdminWithApiKey) { 'enabled' } else { 'fail-closed' }

if ($L3Enabled) {
    Write-Host "  [警告] 该配置启用了语义缓存（cache.l3.enabled=true）。网关会在监听端口" -ForegroundColor Yellow
    Write-Host "         之前探测 Qdrant / embedding / reranker，缺依赖时会直接退出。" -ForegroundColor Yellow
}
Write-Host ("  能力探测: admin_api_keys={0}  allow_admin_with_api_key={1}  l3={2}" -f $HasAdminKeys, $AllowAdminWithApiKey, $L3Enabled)

$GatewayExe = Join-Path $RepoRoot 'bin/gateway.exe'
$MockExe = Join-Path $RepoRoot 'bin/mock-backend.exe'

if (-not $Attach) {
    if (-not $SkipBuild) {
        # 工具链解析：优先项目约定的 MAAS_GATEWAY_GO_BIN，其次 PATH 上的 go。
        # 找不到就跳过编译、回退到 bin/ 下的既有文件 —— 跑验收的机器上没装 Go 是
        # "没有编译器"，不是"网关坏了"，不该让整轮验收以红色报错收场。同理，裸写
        # 'go' 在 $ErrorActionPreference='Stop' 下会让 CommandNotFound 变成终止错误，
        # 连后面的回退分支都走不到，所以这里先解析出可执行文件再调用。
        $goBin = $null
        if ($env:MAAS_GATEWAY_GO_BIN) {
            if (Test-Path -LiteralPath $env:MAAS_GATEWAY_GO_BIN) { $goBin = $env:MAAS_GATEWAY_GO_BIN }
            else { Write-Host "  [警告] MAAS_GATEWAY_GO_BIN 指向的文件不存在: $env:MAAS_GATEWAY_GO_BIN" -ForegroundColor Yellow }
        }
        if (-not $goBin) {
            $goCmd = Get-Command go -ErrorAction SilentlyContinue
            if ($goCmd) { $goBin = $goCmd.Source }
        }

        if (-not $goBin) {
            Write-Host "`n[编译] 未找到 Go 工具链，跳过编译" -ForegroundColor Yellow
            Write-Host "       改用 bin/ 下既有可执行文件；要重新编译请把 go 加入 PATH，" -ForegroundColor DarkGray
            Write-Host "       或设置环境变量 MAAS_GATEWAY_GO_BIN 指向 go.exe。" -ForegroundColor DarkGray
            Add-Note "未找到 Go 工具链（PATH 与 MAAS_GATEWAY_GO_BIN 都没有），跳过 go build，本次使用的是 bin/ 下的既有可执行文件。"
        } else {
            Write-Host "`n[编译] $goBin build ./cmd/gateway ./services/mock-backend" -ForegroundColor Yellow
            Push-Location $RepoRoot
            try {
                $bo1 = & $goBin build -o $GatewayExe ./cmd/gateway 2>&1; $bc1 = $LASTEXITCODE
                $bo2 = & $goBin build -o $MockExe ./services/mock-backend 2>&1; $bc2 = $LASTEXITCODE
            } catch {
                $bo1 = @("$($_.Exception.Message)"); $bo2 = @(); $bc1 = -1; $bc2 = -1
            } finally { Pop-Location }
            if ($bc1 -ne 0 -or $bc2 -ne 0) {
                Write-Host "  编译失败（exit $bc1/$bc2），回退到 bin/ 下的既有可执行文件" -ForegroundColor Yellow
                ($bo1 + $bo2) | Select-Object -First 20 | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
                Add-Note "go build 未成功（exit $bc1/$bc2），本次使用的是 bin/ 下的既有可执行文件。"
            } else {
                Write-Host "  编译完成" -ForegroundColor Green
            }
        }

        # 回退到既有文件时，若它早于源码，这轮结论描述的就是另一个版本 —— 必须说出来，
        # 否则报告看起来一切正常，实际量的是旧二进制。仅告警，不改判定。
        if (Test-Path -LiteralPath $GatewayExe) {
            $srcDirs = @('cmd', 'internal', 'services') |
                ForEach-Object { Join-Path $RepoRoot $_ } | Where-Object { Test-Path -LiteralPath $_ }
            $newestGo = $srcDirs |
                ForEach-Object { Get-ChildItem -LiteralPath $_ -Recurse -File -Filter '*.go' -ErrorAction SilentlyContinue } |
                Sort-Object LastWriteTime -Descending | Select-Object -First 1
            $exeTime = (Get-Item -LiteralPath $GatewayExe).LastWriteTime
            if ($newestGo -and ($newestGo.LastWriteTime - $exeTime).TotalSeconds -gt 60) {
                Write-Host ("  [警告] bin/gateway.exe（{0:yyyy-MM-dd HH:mm}）早于最新源码 {1}（{2:yyyy-MM-dd HH:mm}）" -f `
                            $exeTime, $newestGo.Name, $newestGo.LastWriteTime) -ForegroundColor Yellow
                Add-Note ("bin/gateway.exe 的构建时间（{0:yyyy-MM-dd HH:mm}）早于最新源码 {1}（{2:yyyy-MM-dd HH:mm}），本次结论描述的是该二进制而非当前源码。" -f `
                          $exeTime, $newestGo.Name, $newestGo.LastWriteTime)
            }
        }
    }
    if (-not (Test-Path -LiteralPath $GatewayExe)) { Stop-WithMessage "找不到网关可执行文件: $GatewayExe（可先编译生成，或加 -Attach 复用已在跑的服务）" }
    if (-not (Test-Path -LiteralPath $MockExe)) { Stop-WithMessage "找不到 mock 可执行文件: $MockExe" }

    # 启动前先确认这些端口是空的。见 Get-PortHolder 的注释：端口上已经有别的服务时
    # Start-Svc 会绑定失败，而 Wait-Port 仍会成功，整轮就会静默地测到别人的服务——
    # 报告看不出异常，只有失败用例的模式在暗示配置不对。宁可在起服务前明确停摆。
    $portPlan = @(
        [pscustomobject]@{ What = 'mock-a'; Port = $MockAPort },
        [pscustomobject]@{ What = 'mock-b'; Port = $MockBPort },
        [pscustomobject]@{ What = 'mock-c'; Port = $MockCPort },
        [pscustomobject]@{ What = '直连基线代理'; Port = $BaselinePort }
    )
    # -Attach 模式下网关本来就该由外部提供，不查它。
    if (-not $Attach) { $portPlan += [pscustomobject]@{ What = '网关'; Port = $GatewayPort } }
    $busy = @()
    foreach ($plan in $portPlan) {
        $holder = Get-PortHolder $plan.Port
        if ($holder) {
            $busy += [pscustomobject]@{ What = $plan.What; Port = $plan.Port; Pid = $holder.Pid; Name = $holder.Name; CommandLine = $holder.CommandLine }
        }
    }
    if ($busy.Count -gt 0) {
        Write-Host "`n[致命] 以下端口已被占用，本次无法自建服务：" -ForegroundColor Red
        foreach ($b in $busy) {
            Write-Host ("  {0,-12} 127.0.0.1:{1}  已被 pid={2} {3} 占用" -f $b.What, $b.Port, $b.Pid, $b.Name) -ForegroundColor Red
            if ($b.CommandLine) { Write-Host "               $($b.CommandLine)" -ForegroundColor DarkGray }
        }
        Write-Host ""
        Write-Host "  这些进程不是本脚本起的：本脚本每次结束都会收掉自己拉起的服务。" -ForegroundColor Yellow
        Write-Host "  请先结束它们再重跑，否则整轮会测到另一个服务、但报告看起来毫无异常。" -ForegroundColor Yellow
        Write-Host "  若那确实是你手动起的服务，请改用 -Attach 复用而不要自建。" -ForegroundColor Yellow
        Stop-WithMessage "端口被占用，已中止。"
    }

    Write-Host "`n[启动] mock-a:$MockAPort  mock-b:$MockBPort  mock-c:$MockCPort(-down 故障注入)  gateway:$GatewayPort" -ForegroundColor Yellow
    $common = @('-model-name', 'mock', '-tokens-min', '32', '-tokens-max', '32')
    Start-Svc $MockExe (@('-addr', "127.0.0.1:$MockAPort", '-node-id', 'mock-a', '-base-latency-ms', '120', '-tpot-ms', '8') + $common) 'mock-a'
    Start-Svc $MockExe (@('-addr', "127.0.0.1:$MockBPort", '-node-id', 'mock-b', '-base-latency-ms', '260', '-tpot-ms', '14') + $common) 'mock-b'
    # mock-c 以 -down 启动：它是配置里 mock-small 唯一的上游，用它把
    # "唯一实例不健康"变成确定性用例，而不是靠临时改配置文件制造故障。
    Start-Svc $MockExe @('-addr', "127.0.0.1:$MockCPort", '-node-id', 'mock-c', '-model-name', 'mock-small', '-down') 'mock-c'
    $env:MAAS_GATEWAY_PROJECT_ROOT = $RepoRoot
    Start-Svc $GatewayExe @('-config', $Config, '-listen', "127.0.0.1:$GatewayPort") 'gateway'
    $script:Started = $true

    $mocksUp = (Wait-Port $MockAPort) -and (Wait-Port $MockBPort) -and (Wait-Port $MockCPort)
    $gwUp = Wait-Port $GatewayPort 30
    if (-not $gwUp) {
        Write-Host "`n[致命] 网关未在 30 秒内监听 $GatewayPort。原始日志：" -ForegroundColor Red
        Show-LogTail (Join-Path $SvcDir 'gateway.err.log') 25
        Show-LogTail (Join-Path $SvcDir 'gateway.out.log') 25
        Stop-AllServices
        Stop-WithMessage "网关启动失败。若配置启用了语义缓存（l3.enabled=true），请改用 config/config.nogate.yaml。"
    }
    if (-not $mocksUp) {
        Write-Host "  [警告] 部分 mock 后端未监听，相关用例会失败" -ForegroundColor Yellow
        Add-Note "有 mock 后端未在超时内监听，请查看 services/*.err.log。"
    }

    # 等健康探测跑完第一轮：collector.health_interval_ms=3000。不等的话 mock-c
    # 还没被标记为不健康，D1 会得到 200 而不是 502，用例会假失败。
    Start-Sleep -Seconds 4
    Write-Host "  服务已就绪" -ForegroundColor Green
} else {
    Write-Host "`n[连接模式] 不启停服务，直接使用 $Base" -ForegroundColor Yellow
    # Invoke-Gw 的 -SkipHttpErrorCheck 只兜住 4xx/5xx；端口没人监听时它直接抛。
    # -Attach 用错时这正是最可能发生的情况，所以单独接住，给一句能照做的提示。
    $hz0 = try { Invoke-Gw GET '/healthz' } catch { $null }
    if (-not $hz0) {
        Stop-WithMessage "连不上 $Base —— 该端口没有服务在监听。请先启动网关，或去掉 -Attach 让本脚本自己拉起服务。"
    }
    if ($hz0.status -ne 200) {
        Stop-WithMessage "$Base/healthz 返回 $($hz0.status)，网关状态异常，无法继续。"
    }
}

$GatewaySha = if (Test-Path -LiteralPath $GatewayExe) {
    (Get-FileHash -LiteralPath $GatewayExe -Algorithm SHA256).Hash.ToLowerInvariant()
} else { '(未知)' }
$Auth = @{ Authorization = "Bearer $ApiKey" }
$script:Fatal = $null

# ============================================================================
# 用例
# ============================================================================

try {
    Write-Host "`n[A] 就绪与启动" -ForegroundColor Cyan

    $hz = Invoke-Gw GET '/healthz'
    $hzj = Convert-ToJsonOrNull $hz.body
    Assert-Case 'A1' 'A 就绪与启动' 'GET /healthz 返回 200 且 status=ok' `
        ($hz.status -eq 200 -and (Get-Prop $hzj 'status') -eq 'ok') 'HTTP 200, status=ok' "HTTP $($hz.status), $($hz.body)" $hz.ms

    $rz = Invoke-Gw GET '/readyz'
    $rzj = Convert-ToJsonOrNull $rz.body
    $readyModels = [int](Get-Prop $rzj 'ready_models')
    Assert-Case 'A2' 'A 就绪与启动' 'GET /readyz 返回 200 且 ready_models>=1' `
        ($rz.status -eq 200 -and $readyModels -ge 1) 'HTTP 200, ready_models>=1' "HTTP $($rz.status), ready_models=$readyModels" $rz.ms

    $ep = Get-Prop $rzj 'endpoints_by_model'
    $epCount = if ($ep) { @($ep.PSObject.Properties).Count } else { 0 }
    Assert-Case 'A3' 'A 就绪与启动' 'readyz 给出按模型的候选实例统计' ($epCount -ge 1) `
        '至少 1 个模型的候选统计' "endpoints_by_model 条目数=$epCount" $rz.ms
    if ($rzj) { Add-Note ("readyz: " + ($rz.body -replace '\s+', ' ')) }

    Write-Host "`n[B] 鉴权" -ForegroundColor Cyan

    $body0 = New-ChatBody "鉴权探针 $RunNonce"
    $r = Invoke-Gw POST '/v1/chat/completions' $body0
    $j = Convert-ToJsonOrNull $r.body
    Assert-Case 'B1' 'B 鉴权' '缺少 API Key 返回 401 missing_api_key' `
        ($r.status -eq 401 -and (Get-Prop $j 'error.code') -eq 'missing_api_key') `
        'HTTP 401, code=missing_api_key' "HTTP $($r.status), code=$(Get-Prop $j 'error.code')" $r.ms

    $r = Invoke-Gw POST '/v1/chat/completions' $body0 @{ Authorization = 'Bearer sk-wrong-key' }
    $j = Convert-ToJsonOrNull $r.body
    Assert-Case 'B2' 'B 鉴权' '错误 API Key 返回 401 invalid_api_key' `
        ($r.status -eq 401 -and (Get-Prop $j 'error.code') -eq 'invalid_api_key') `
        'HTTP 401, code=invalid_api_key' "HTTP $($r.status), code=$(Get-Prop $j 'error.code')" $r.ms

    $r = Invoke-Gw GET '/v1/models' $null $Auth
    $j = Convert-ToJsonOrNull $r.body
    Assert-Case 'B3' 'B 鉴权' '正确 API Key 可访问 /v1/models' `
        ($r.status -eq 200 -and (Get-Prop $j 'object') -eq 'list') 'HTTP 200, object=list' `
        "HTTP $($r.status), object=$(Get-Prop $j 'object')" $r.ms

    $data = Get-Prop $j 'data'
    $modelIds = if ($data) { @($data | ForEach-Object { $_.id }) } else { @() }
    Assert-Case 'B4' 'B 鉴权' "模型列表包含 $Model" ($modelIds -contains $Model) `
        "$Model 在列表中" ("列表: " + ($modelIds -join ', ')) $r.ms

    $r = Invoke-Gw GET '/debug/instances'
    Assert-Case 'B5' 'B 鉴权' '受保护的 /debug/instances 无 Key 返回 401' ($r.status -eq 401) 'HTTP 401' "HTTP $($r.status)" $r.ms

    $hNo = (Invoke-Gw GET '/healthz').status
    $mNo = (Invoke-Gw GET '/metrics').status
    Assert-Case 'B6' 'B 鉴权' '/healthz 与 /metrics 免鉴权（运维探针可抓取）' `
        ($hNo -eq 200 -and $mNo -eq 200) '/healthz=200, /metrics=200' "/healthz=$hNo, /metrics=$mNo"

    Write-Host "`n[C] 参数校验与错误契约" -ForegroundColor Cyan

    $r = Invoke-Gw POST '/v1/chat/completions' '{not-json' $Auth
    $j = Convert-ToJsonOrNull $r.body
    Assert-Case 'C1' 'C 参数校验' '非法 JSON 返回 400 invalid_json' `
        ($r.status -eq 400 -and (Get-Prop $j 'error.code') -eq 'invalid_json') `
        'HTTP 400, code=invalid_json' "HTTP $($r.status), code=$(Get-Prop $j 'error.code')" $r.ms

    $r = Invoke-Gw POST '/v1/chat/completions' @{ model = 'gpt-does-not-exist'; messages = @(@{ role = 'user'; content = 'hi' }) } $Auth
    $j = Convert-ToJsonOrNull $r.body
    Assert-Case 'C2' 'C 参数校验' '未注册模型返回 404 model_not_found' `
        ($r.status -eq 404 -and (Get-Prop $j 'error.code') -eq 'model_not_found') `
        'HTTP 404, code=model_not_found' "HTTP $($r.status), code=$(Get-Prop $j 'error.code')" $r.ms

    $r = Invoke-Gw POST '/v1/chat/completions' @{ model = $Model } $Auth
    $j = Convert-ToJsonOrNull $r.body
    Assert-Case 'C3' 'C 参数校验' '缺少 messages 返回 400 missing_required_parameter' `
        ($r.status -eq 400 -and (Get-Prop $j 'error.code') -eq 'missing_required_parameter') `
        'HTTP 400, code=missing_required_parameter' "HTTP $($r.status), code=$(Get-Prop $j 'error.code')" $r.ms

    $r = Invoke-Gw POST '/v1/chat/completions' '{not-json' $Auth
    $j = Convert-ToJsonOrNull $r.body
    $shaped = ($null -ne (Get-Prop $j 'error')) -and ($null -ne (Get-Prop $j 'error.type')) `
        -and ($null -ne (Get-Prop $j 'error.code')) -and ($null -ne (Get-Prop $j 'error.message'))
    Assert-Case 'C4' 'C 参数校验' '错误体符合 OpenAI 结构（error.type/code/message）' `
        $shaped 'error{message,type,code}' ($r.body -replace '\s+', ' ') $r.ms

    Write-Host "`n[D] 上游可用性" -ForegroundColor Cyan

    $r = Invoke-Gw POST '/v1/chat/completions' (@{ model = 'mock-small'; messages = @(@{ role = 'user'; content = 'hi' }); temperature = 0; max_tokens = 16 }) $Auth
    $j = Convert-ToJsonOrNull $r.body
    Assert-Case 'D1' 'D 上游可用性' '唯一实例不健康时返回 502 no_available_backend（不静默降级）' `
        ($r.status -eq 502 -and (Get-Prop $j 'error.code') -eq 'no_available_backend') `
        'HTTP 502, code=no_available_backend' "HTTP $($r.status), code=$(Get-Prop $j 'error.code')" $r.ms

    Write-Host "`n[E] 非流式请求" -ForegroundColor Cyan

    $promptCore = "端到端验收固定提示词 $RunNonce：用一句话说明网关的作用。"
    $r = Invoke-Gw POST '/v1/chat/completions' (New-ChatBody $promptCore 48) $Auth
    $j = Convert-ToJsonOrNull $r.body
    $choices = Get-Prop $j 'choices'
    $eOk = ($r.status -eq 200) -and ((Get-Prop $j 'object') -eq 'chat.completion') -and $choices -and @($choices).Count -ge 1
    Assert-Case 'E1' 'E 非流式' '返回 200 且 object=chat.completion' $eOk 'HTTP 200, object=chat.completion' `
        "HTTP $($r.status), object=$(Get-Prop $j 'object')" $r.ms

    $nsContent = if ($eOk) { [string](Get-Prop $choices[0] 'message.content') } else { '' }
    Assert-Case 'E2' 'E 非流式' 'choices[0].message.content 非空' ($nsContent.Length -gt 0) `
        '内容长度 > 0' "长度=$($nsContent.Length)" $r.ms

    $tot = [int](Get-Prop $j 'usage.total_tokens')
    Assert-Case 'E3' 'E 非流式' 'usage.total_tokens > 0' ($tot -gt 0) 'total_tokens > 0' "total_tokens=$tot" $r.ms

    $bid = Get-HeaderValue $r.headers 'X-Backend-Id'
    Assert-Case 'E4' 'E 非流式' '回传 X-Backend-Id（可追溯到具体实例）' ([bool]$bid) '存在且非空' "X-Backend-Id=$bid" $r.ms

    $rid = Get-HeaderValue $r.headers 'X-Request-ID'
    $strat = Get-HeaderValue $r.headers 'X-Route-Strategy'
    Assert-Case 'E5' 'E 非流式' '回传 X-Request-ID 与 X-Route-Strategy' ([bool]$rid -and [bool]$strat) `
        '两个头均存在' "X-Request-ID=$rid, X-Route-Strategy=$strat" $r.ms

    # 这条既是用例也是后面前置条件：F 组要拿本次非流式的正文作为"标准答案"，
    # 前提是它真的走了后端，而不是回放了别的请求留下的缓存。
    $eCache = Get-HeaderValue $r.headers 'X-Cache-Status'
    Assert-Case 'E6' 'E 非流式' '本次非流式请求未经缓存（可作为流式对照的标准答案）' `
        ($eCache -eq 'MISS') 'X-Cache-Status=MISS' "X-Cache-Status=$eCache" $r.ms
    Add-Measure '非流式冷请求 (MISS)' 'nonstream' $r.status $eCache $bid $r.ms $r.ms 0

    Write-Host "`n[F] 流式请求" -ForegroundColor Cyan

    # 先清空缓存。这一步是必须的：缓存回放是**单个 data 帧**、没有首帧 role 帧、
    # 也没有解码过程，如果让流式请求命中缓存，F2/F4/F6 测到的就是缓存回放而不是
    # SSE 传输链路，会把"缓存正确"误报成"流式有问题"。
    # 清空之后本次流式请求与 E 组用同一提示词但都是 MISS，两者来自后端的两次
    # 独立生成（mock 是确定性的），因此 F5 的比对不构成循环论证。
    [void](Invoke-Gw POST '/debug/cache?action=reset' $null $Auth)

    $stBody = New-ChatBody $promptCore 48
    $stBody.stream = $true
    $st = Invoke-GwStream $stBody
    $stCache = Get-HeaderValue $st.headers 'X-Cache-Status'
    $stBackend = Get-HeaderValue $st.headers 'X-Backend-Id'

    Assert-Case 'F0' 'F 流式' '本次流式请求未经缓存（确保测的是真实传输链路）' `
        ($stCache -ne 'HIT' -and $stBackend) 'X-Cache-Status != HIT 且带 X-Backend-Id' `
        "X-Cache-Status=$stCache, X-Backend-Id=$stBackend" $st.totalMs

    Assert-Case 'F1' 'F 流式' 'Content-Type = text/event-stream' `
        ($st.status -eq 200 -and $st.contentType -like 'text/event-stream*') 'text/event-stream' $st.contentType $st.totalMs

    Assert-Case 'F2' 'F 流式' '首帧为 role 帧（content=null），正文在后续帧' `
        ($st.roleNullFrame -and $st.chunks -ge 2) '首帧 content=null 且总帧数>=2' `
        "roleNullFrame=$($st.roleNullFrame), chunks=$($st.chunks)" $st.totalMs

    Assert-Case 'F3' 'F 流式' '以 data: [DONE] 收尾' $st.sawDone '收到 [DONE]' "sawDone=$($st.sawDone)" $st.totalMs

    Assert-Case 'F4' 'F 流式' 'TTFT 显著小于总时长（未被整体缓冲）' `
        ($st.ttftMs -gt 0 -and $st.ttftMs -lt ($st.totalMs * 0.7)) 'ttft < total*0.7' `
        ("ttft={0:N1}ms total={1:N1}ms" -f $st.ttftMs, $st.totalMs) $st.totalMs

    # 归一化：mock 会在正文前缀里带自己的实例 id（[mock:mock-a]）。同一提示词被不同
    # 实例处理时前缀不同，那不是缓存或流式的问题，比较前先剥掉。
    # 比对的双方是同提示词的两次独立 MISS（E 组非流式、F 组流式），不存在缓存回放
    # 自证的情况：若 SSE 重组丢帧或多拼，这里会不等。
    $nsNorm = ([regex]::Replace($nsContent, '^\[mock:[^\]]+\]\s*', '')).Trim()
    $stNorm = ([regex]::Replace($st.content, '^\[mock:[^\]]+\]\s*', '')).Trim()
    Assert-Case 'F5' 'F 流式' '流式拼接内容与非流式内容一致（SSE 重组正确）' `
        ($nsNorm.Length -gt 0 -and $nsNorm -eq $stNorm) '两者去 mock 前缀后逐字相同' `
        "非流式=$($nsNorm.Length)字 流式=$($stNorm.Length)字 相同=$($nsNorm -eq $stNorm)" $st.totalMs
    Add-Measure '流式请求' 'stream' $st.status $stCache $stBackend $st.ttftMs $st.totalMs $st.chunks

    # 纯解码 TPOT 只有真正走到后端的流式请求才有（缓存回放没有解码过程，
    # decode_observation.reason = no_last_token）。F0 已经保证了本次是 MISS，
    # 所以这里能拿到有效样本。
    $logPath = Join-Path $SvcDir 'gateway.out.log'
    $accessRows = @(Read-AccessLog $logPath)
    $tpotRows = @($accessRows | Where-Object { (Get-Prop $_ 'tpot_pure_valid') -eq $true })
    Assert-Case 'F6' 'F 流式' '流式请求在服务端记录了纯解码 TPOT（tpot_pure_valid=true）' `
        ($tpotRows.Count -ge 1) '至少 1 条 tpot_pure_valid=true' "有效样本=$($tpotRows.Count)"

    Write-Host "`n[G] 精确缓存" -ForegroundColor Cyan

    $reset = Invoke-Gw POST '/debug/cache?action=reset' $null $Auth
    Assert-Case 'G0' 'G 精确缓存' 'POST /debug/cache?action=reset 可清空缓存（对照实验前提）' `
        ($reset.status -eq 200) 'HTTP 200' "HTTP $($reset.status): $($reset.body -replace '\s+',' ')" $reset.ms

    $gp = "缓存探针 $RunNonce：请用一句话说明什么是精确缓存。"
    $gBody = New-ChatBody $gp 48

    $r1 = Invoke-Gw POST '/v1/chat/completions' $gBody $Auth
    $c1 = Get-HeaderValue $r1.headers 'X-Cache-Status'
    $b1 = Get-HeaderValue $r1.headers 'X-Backend-Id'
    Assert-Case 'G1' 'G 精确缓存' '首次请求为 MISS' ($c1 -eq 'MISS') 'X-Cache-Status=MISS' "X-Cache-Status=$c1" $r1.ms
    Add-Measure '缓存冷请求 (MISS)' 'nonstream' $r1.status $c1 $b1 $r1.ms $r1.ms 0

    $r2 = Invoke-Gw POST '/v1/chat/completions' $gBody $Auth
    $c2 = Get-HeaderValue $r2.headers 'X-Cache-Status'
    $l2 = Get-HeaderValue $r2.headers 'X-Cache-Layer'
    $b2 = Get-HeaderValue $r2.headers 'X-Backend-Id'
    Assert-Case 'G2' 'G 精确缓存' '相同请求再次发起为 HIT' ($c2 -eq 'HIT') 'X-Cache-Status=HIT' "X-Cache-Status=$c2" $r2.ms
    Assert-Case 'G3' 'G 精确缓存' '命中时给出 X-Cache-Layer（区分 L1/L2）' ([bool]$l2) '存在且非空' "X-Cache-Layer=$l2" $r2.ms

    $ct1 = [string](Get-Prop (Convert-ToJsonOrNull $r1.body) 'choices[0].message.content')
    $ct2 = [string](Get-Prop (Convert-ToJsonOrNull $r2.body) 'choices[0].message.content')
    Assert-Case 'G4' 'G 精确缓存' '命中回放的内容与首次逐字相同' ($ct1.Length -gt 0 -and $ct1 -eq $ct2) `
        '两次内容完全一致' "len1=$($ct1.Length) len2=$($ct2.Length) equal=$($ct1 -eq $ct2)" $r2.ms

    Assert-Case 'G5' 'G 精确缓存' '命中不经过后端（无 X-Backend-Id）' (-not $b2) 'X-Backend-Id 缺席' "X-Backend-Id=$b2" $r2.ms
    Add-Measure '缓存热请求 (HIT)' 'nonstream' $r2.status $c2 $b2 $r2.ms $r2.ms 0

    $speedup = if ($r2.ms -gt 0) { $r1.ms / $r2.ms } else { 0 }
    Assert-Case 'G6' 'G 精确缓存' '命中的端到端耗时显著低于未命中' ($r2.ms -lt $r1.ms * 0.5) 'hit < miss*0.5' `
        ("miss={0:N1}ms hit={1:N1}ms 提速={2:N2}x" -f $r1.ms, $r2.ms, $speedup)

    $r3 = Invoke-Gw POST '/v1/chat/completions' (New-ChatBody $gp 64) $Auth
    $c3 = Get-HeaderValue $r3.headers 'X-Cache-Status'
    Assert-Case 'G7' 'G 精确缓存' 'max_tokens 变化回到 MISS（键含 max_tokens，不串答案）' `
        ($c3 -eq 'MISS') 'X-Cache-Status=MISS' "X-Cache-Status=$c3" $r3.ms
    Add-Measure 'max_tokens 变化' 'nonstream' $r3.status $c3 (Get-HeaderValue $r3.headers 'X-Backend-Id') $r3.ms $r3.ms 0

    $r4 = Invoke-Gw POST '/v1/chat/completions' (New-ChatBody $gp 48 -System '你是一名严谨的技术助手。') $Auth
    $c4 = Get-HeaderValue $r4.headers 'X-Cache-Status'
    Assert-Case 'G8' 'G 精确缓存' 'system 变化回到 MISS（键含 system）' `
        ($c4 -eq 'MISS') 'X-Cache-Status=MISS' "X-Cache-Status=$c4" $r4.ms
    Add-Measure 'system 变化' 'nonstream' $r4.status $c4 (Get-HeaderValue $r4.headers 'X-Backend-Id') $r4.ms $r4.ms 0

    $r5 = Invoke-Gw POST '/v1/chat/completions' (New-ChatBody $gp 48 -Temperature 0.7) $Auth
    $c5 = Get-HeaderValue $r5.headers 'X-Cache-Status'
    Assert-Case 'G9' 'G 精确缓存' 'temperature>0 为 BYPASS（采样请求不缓存）' `
        ($c5 -eq 'BYPASS') 'X-Cache-Status=BYPASS' "X-Cache-Status=$c5" $r5.ms
    Add-Measure 'temperature=0.7' 'nonstream' $r5.status $c5 (Get-HeaderValue $r5.headers 'X-Backend-Id') $r5.ms $r5.ms 0

    $r6 = Invoke-Gw POST '/v1/chat/completions' $gBody (@{ Authorization = "Bearer $ApiKey"; 'X-Cache-Control' = 'no-cache' })
    $c6 = Get-HeaderValue $r6.headers 'X-Cache-Status'
    Assert-Case 'G10' 'G 精确缓存' 'X-Cache-Control: no-cache 强制 BYPASS' `
        ($c6 -eq 'BYPASS') 'X-Cache-Status=BYPASS' "X-Cache-Status=$c6" $r6.ms
    Add-Measure 'no-cache 绕过' 'nonstream' $r6.status $c6 (Get-HeaderValue $r6.headers 'X-Backend-Id') $r6.ms $r6.ms 0

    $dc = Invoke-Gw GET '/debug/cache' $null $Auth
    $dcj = Convert-ToJsonOrNull $dc.body
    $dcHits = [int](Get-Prop $dcj 'hits')
    $dcMiss = [int](Get-Prop $dcj 'misses')
    $dcBy = [int](Get-Prop $dcj 'bypassed')
    Assert-Case 'G11' 'G 精确缓存' '/debug/cache 的计数与观测到的状态一致' `
        ($dcHits -ge 1 -and $dcMiss -ge 3 -and $dcBy -ge 2) 'hits>=1, misses>=3, bypassed>=2' `
        "hits=$dcHits misses=$dcMiss bypassed=$dcBy hit_rate=$(Get-Prop $dcj 'hit_rate')" $dc.ms

    Write-Host "`n[H] 并发击穿保护（SingleFlight）" -ForegroundColor Cyan

    $before = Convert-ToJsonOrNull (Invoke-Gw GET '/debug/cache' $null $Auth).body
    $beforeMerged = [int](Get-Prop $before 'singleflight_merged')

    $concBody = New-ChatBody "并发击穿探针 $RunNonce：8 路同时到达的相同请求。" 48 | ConvertTo-Json -Depth 12 -Compress
    $concResults = @(1..8 | ForEach-Object -Parallel {
            $u = $using:Base
            $k = $using:ApiKey
            $b = $using:concBody
            try {
                $swc = [System.Diagnostics.Stopwatch]::StartNew()
                $resp = Invoke-WebRequest -Uri "$u/v1/chat/completions" -Method POST `
                    -Headers @{ Authorization = "Bearer $k" } -ContentType 'application/json' `
                    -Body $b -SkipHttpErrorCheck -TimeoutSec 60
                $swc.Stop()
                $cs = $resp.Headers['X-Cache-Status']
                if ($cs -is [array]) { $cs = $cs[0] }
                $cc = ''
                try { $cc = [string]($resp.Content | ConvertFrom-Json).choices[0].message.content } catch { }
                [pscustomobject]@{ status = [int]$resp.StatusCode; cache = [string]$cs; content = $cc; ms = $swc.Elapsed.TotalMilliseconds }
            } catch {
                [pscustomobject]@{ status = 0; cache = ''; content = ''; ms = 0 }
            }
        } -ThrottleLimit 8)

    $after = Convert-ToJsonOrNull (Invoke-Gw GET '/debug/cache' $null $Auth).body
    $afterMerged = [int](Get-Prop $after 'singleflight_merged')
    $mergedDelta = $afterMerged - $beforeMerged

    Assert-Case 'H1' 'H 并发合并' '8 路并发相同冷请求被合并（singleflight_merged 增加）' `
        ($mergedDelta -ge 1) 'singleflight_merged 增量 >= 1' "增量=$mergedDelta（$beforeMerged -> $afterMerged）"

    $concOk = @($concResults | Where-Object { $_.status -eq 200 })
    $distinct = @($concOk | ForEach-Object { $_.content } | Sort-Object -Unique)
    Assert-Case 'H2' 'H 并发合并' '8 路并发全部 200 且内容一致' `
        ($concOk.Count -eq 8 -and $distinct.Count -eq 1) '8 个 200，内容唯一' `
        "成功=$($concOk.Count)/8, 不同内容数=$($distinct.Count)"
    foreach ($cr in $concOk) { Add-Measure '并发请求' 'nonstream' $cr.status $cr.cache '' $cr.ms $cr.ms 0 }

    Write-Host "`n[I] 路由与后端分布" -ForegroundColor Cyan

    # 串行 12 条：这里断言的是「落点合法」，不是「必须分散」。
    # 早先这里断言「串行 12 条必须覆盖 2 个实例」，实测有约三成概率 12 条全落 mock-a
    # 而判失败 —— 那是把正确行为当成缺陷：实例都不忙时，代价函数选更快的 mock-a
    # 本来就是对的。分散只在实例变忙、代价接近时才该发生，所以下面用并发去验它。
    $legalBackends = @('mock-a', 'mock-b')
    $backendCount = @{}
    $illegalBackends = [System.Collections.Generic.List[string]]::new()
    $missingHeader = 0
    for ($i = 1; $i -le 12; $i++) {
        $rb = Invoke-Gw POST '/v1/chat/completions' (New-ChatBody "分布探针 $RunNonce 第 $i 条：请说明调度策略 $i。" 32) $Auth
        $bb = Get-HeaderValue $rb.headers 'X-Backend-Id'
        if (-not $bb) { $missingHeader++; continue }
        $backendCount[$bb] = ([int]$backendCount[$bb]) + 1
        if ($bb -notin $legalBackends) { $illegalBackends.Add($bb) }
    }
    $distKeys = @($backendCount.Keys)
    $distDesc = ($backendCount.GetEnumerator() | Sort-Object Name | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', '
    Assert-Case 'I1' 'I 路由与分布' '12 条串行请求的落点都是已配置的实例（不回落到 mock-c）' `
        ($backendCount.Count -ge 1 -and $missingHeader -eq 0 -and $illegalBackends.Count -eq 0) `
        "X-Backend-Id 非空且属于 mock-a / mock-b" `
        "分布: $distDesc; 缺头=$missingHeader; 非法落点=$(if ($illegalBackends.Count) { $illegalBackends -join ',' } else { '无' })"
    Add-Note "后端分布: $distDesc"

    # 并发 16 条：这才是有意义的「分散」断言 —— 实例变忙后代价函数应当分流。
    # 请求各自不同，避免命中缓存把请求挡在后端之前（命中不走后端，就测不到调度）。
    $spreadBodies = @(1..16 | ForEach-Object {
            (New-ChatBody "并发分布探针 $RunNonce 第 $_ 条：请说明调度策略。" 32 | ConvertTo-Json -Depth 12 -Compress)
        })
    $spreadResults = @(1..16 | ForEach-Object -Parallel {
            $u = $using:Base
            $k = $using:ApiKey
            # $using: 后面不能直接跟下标（会被当成 $using:(expr)），先落到本地变量再取。
            $bodies = $using:spreadBodies
            $b = $bodies[$_ - 1]
            try {
                $resp = Invoke-WebRequest -Uri "$u/v1/chat/completions" -Method POST `
                    -Headers @{ Authorization = "Bearer $k" } -ContentType 'application/json' `
                    -Body $b -SkipHttpErrorCheck -TimeoutSec 60
                $bid = $resp.Headers['X-Backend-Id']
                if ($bid -is [array]) { $bid = $bid[0] }
                [pscustomobject]@{ status = [int]$resp.StatusCode; backend = [string]$bid }
            } catch {
                [pscustomobject]@{ status = 0; backend = '' }
            }
        } -ThrottleLimit 16)

    $spreadOk = @($spreadResults | Where-Object { $_.status -eq 200 -and $_.backend })
    $spreadCount = @{}
    foreach ($s in $spreadOk) { $spreadCount[$s.backend] = ([int]$spreadCount[$s.backend]) + 1 }
    $spreadDesc = ($spreadCount.GetEnumerator() | Sort-Object Name | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', '
    Assert-Case 'I2' 'I 路由与分布' '16 路并发时请求分散到 2 个实例（实例变忙后按代价分流）' `
        (@($spreadCount.Keys).Count -ge 2) '至少 2 个不同 X-Backend-Id' `
        "成功=$($spreadOk.Count)/16, 分布: $spreadDesc"
    Add-Note "并发 16 条的后端分布: $spreadDesc"

    # 重新读一遍日志：上面 12 条分布探针刚刚跑完，用 F 组那时的快照会漏掉它们。
    $accessRows = @(Read-AccessLog $logPath)
    $withExplain = @($accessRows | Where-Object { (Get-Prop $_ 'route_explain') })
    Assert-Case 'I3' 'I 路由与分布' '访问道日志记录 route_explain（决策可解释）' `
        ($withExplain.Count -ge 1) '至少 1 条含 route_explain' "含决策依据的请求数=$($withExplain.Count)/$($accessRows.Count)"

    Write-Host "`n[J] 可观测性" -ForegroundColor Cyan

    $mx = Invoke-Gw GET '/metrics'
    Assert-Case 'J1' 'J 可观测性' '/metrics 暴露 routecache_requests_total' `
        ($mx.body -match 'routecache_requests_total') '存在该指标' "匹配=$([bool]($mx.body -match 'routecache_requests_total'))" $mx.ms
    Assert-Case 'J2' 'J 可观测性' '/metrics 暴露 routecache_ttft_seconds' `
        ($mx.body -match 'routecache_ttft_seconds') '存在该指标' "匹配=$([bool]($mx.body -match 'routecache_ttft_seconds'))" $mx.ms

    $di = Invoke-Gw GET '/debug/instances' $null $Auth
    $dij = Convert-ToJsonOrNull $di.body
    $inst = Get-Prop $dij 'instances'
    $instances = if ($inst) { @($inst) } else { @() }
    $healthy = @($instances | Where-Object { $_.healthy -eq $true })
    Assert-Case 'J3' 'J 可观测性' '/debug/instances 列出实例及其健康/熔断状态' `
        ($instances.Count -ge 2 -and $healthy.Count -ge 1) '至少 2 个实例、至少 1 个健康' `
        "实例=$($instances.Count) 健康=$($healthy.Count) 明细=$(($instances | ForEach-Object { "$($_.id):$($_.healthy)/$($_.breaker)" }) -join ', ')" $di.ms

    $da = Invoke-Gw GET '/debug/affinity' $null $Auth
    $daj = Convert-ToJsonOrNull $da.body
    Assert-Case 'J4' 'J 可观测性' '/debug/affinity 返回前缀亲和运行状态' `
        ($da.status -eq 200 -and $null -ne (Get-Prop $daj 'enabled')) 'HTTP 200 且含 enabled' `
        "HTTP $($da.status), enabled=$(Get-Prop $daj 'enabled')" $da.ms

    $dr = Invoke-Gw GET '/debug/ratelimit' $null $Auth
    $drj = Convert-ToJsonOrNull $dr.body
    Assert-Case 'J5' 'J 可观测性' '/debug/ratelimit 返回限流统计' `
        ($dr.status -eq 200 -and $null -ne (Get-Prop $drj 'enabled')) 'HTTP 200 且含 enabled' `
        "HTTP $($dr.status), enabled=$(Get-Prop $drj 'enabled')" $dr.ms

    Write-Host "`n[K] 管理面" -ForegroundColor Cyan

    $am = Invoke-Gw GET '/admin/models' $null $Auth
    $amj = Convert-ToJsonOrNull $am.body
    if ($AdminExpected -eq 'fail-closed') {
        Assert-Case 'K1' 'K 管理面' '未配置 admin_api_keys 时管理面失败关闭（403 admin_not_configured）' `
            ($am.status -eq 403 -and (Get-Prop $amj 'error.code') -eq 'admin_not_configured') `
            'HTTP 403, code=admin_not_configured' "HTTP $($am.status), code=$(Get-Prop $amj 'error.code')" $am.ms
    } else {
        Assert-Case 'K1' 'K 管理面' '已配置管理密钥时 /admin/models 可访问' ($am.status -eq 200) `
            'HTTP 200' "HTTP $($am.status), code=$(Get-Prop $amj 'error.code')" $am.ms
    }
    Add-Note "管理面判定依据：配置 $ConfigBaseName 中 admin_api_keys=$HasAdminKeys、allow_admin_with_api_key=$AllowAdminWithApiKey。"
    Add-Note "管理面的期望值是按配置文件探测出来的，不是写死的：换一份配置跑，断言会自动跟着变。"

    # ---- 直连基线 vs 经过网关：TTFT / TPOT 对照（真实并发压测）----
    # 放在所有用例之后：它耗时长（默认 2 面 × 3 轮 × 1200 条，约 5 分钟），
    # 而且中途会清缓存，必须排在缓存用例（G 组）之后，否则会把它们测脏。
    if ($SkipCompare) {
        Add-Note '已用 -SkipCompare 跳过「直连基线 vs 经过网关」的 TTFT / TPOT 对照。'
    } else {
        Write-Host "`n[对照] 直连基线 vs 经过网关（真实并发压测）" -ForegroundColor Cyan
        $script:Compare = Invoke-BaselineCompare -Concurrency $CompareConcurrency `
            -Requests $CompareRequests -Rate $CompareRate -Rounds $CompareRounds
        if (-not $script:Compare.ok) {
            Add-Note $script:Compare.reason
        } else {
            Add-Note "对照口径：真实并发压测（loadgen 回放同一条轨迹），统计取赛题口径的 TTFT P99 与 TPOT 均值。直连面是 bin\baseline.exe 在多个后端之间轮询转发，对应「朴素直连代理」基线口径；不直连单个实例，否则基线会被慢副本拖成不公平的靶子。"
            Add-Note "提升幅度强烈依赖并发度：同一份配置实测并发 12/24/48 对应 TPOT 提升 23%/45%/69%，所以本轮的百分比必须连同并发度 $($script:Compare.concurrency) 一起读，不能单独引用。"
            Add-Note "每轮进网关面前都会清空精确缓存，两面都从冷态开始；逐轮交换两面顺序，抵消「谁先跑谁占便宜」。"
            Add-Note "本轮对照不是决赛计分结果：并发度、轨迹长度、后端参数都与正式跑测不同。正式数字见交付材料，此处刻意不互相引用。"
        }
    }
} catch {
    $script:Fatal = $_
    # 把脚本行号带进"实测"列：报告是离线看的，没有行号就只能靠复现来定位。
    Add-Case 'Z1' 'Z 运行完整性' '测试执行未中途中断' 'FAIL' '无异常' `
        "$($_.Exception.Message)（脚本第 $($_.InvocationInfo.ScriptLineNumber) 行）"
} finally {
    # 无论中间是否抛异常都要停服务，否则端口会一直被占着，下次运行必然失败。
    # 判据不能只看 $script:Started：-Attach 模式下主服务是别人拉起来的，
    # 但对照小节仍会自己起一个 bin\baseline.exe，那一个必须收掉。
    if ($script:Started -or @($script:Procs).Count -gt 0) {
        Write-Host "`n[收尾] 停止本次拉起的服务" -ForegroundColor Yellow
        Stop-AllServices
    }
}

# ============================================================================
# 汇总
# ============================================================================

$script:Cases | ForEach-Object {
    if ($_.result -eq 'FAIL') { Write-Host "  失败用例: $($_.id) $($_.name)" -ForegroundColor Red }
}

$pass = @($script:Cases | Where-Object { $_.result -eq 'PASS' }).Count
$fail = @($script:Cases | Where-Object { $_.result -eq 'FAIL' }).Count
$skip = @($script:Cases | Where-Object { $_.result -eq 'SKIP' }).Count
$total = $script:Cases.Count
$rate = if ($total -gt 0) { [Math]::Round(100.0 * $pass / $total, 1) } else { 0 }

Write-Host "`n=== 汇总 ===" -ForegroundColor Cyan
Write-Host ("  通过 {0} / 失败 {1} / 跳过 {2} / 合计 {3}   通过率 {4}%" -f $pass, $fail, $skip, $total, $rate) `
    -ForegroundColor $(if ($fail -eq 0) { 'Green' } else { 'Red' })

$script:Measures | Export-Csv -Path (Join-Path $OutDir 'requests.csv') -NoTypeInformation -Encoding UTF8

$summary = [pscustomobject]@{
    generated_at   = (Get-Date).ToString('yyyy-MM-dd HH:mm:ss')
    repo_root      = $RepoRoot
    config_path    = $Config
    config_name    = $ConfigBaseName
    config_sha256  = $ConfigSha
    gateway_sha256 = $GatewaySha
    script_sha256  = (Get-FileHash -LiteralPath $PSCommandPath -Algorithm SHA256).Hash.ToLowerInvariant()
    base_url       = $Base
    model          = $Model
    api_key_masked = if ($ApiKey.Length -gt 8) { $ApiKey.Substring(0, 8) + '****' } else { '****' }
    attached       = [bool]$Attach
    capability     = [pscustomobject]@{
        admin_keys = $HasAdminKeys; allow_admin_with_api_key = $AllowAdminWithApiKey; l3_enabled = $L3Enabled
    }
    summary        = [pscustomobject]@{ total = $total; pass = $pass; fail = $fail; skip = $skip; rate = $rate }
    cases          = $script:Cases
    measurements   = $script:Measures
    # 直连 vs 网关的对照。$null = 本次没跑（-SkipCompare 或直连端口不可用）。
    baseline_compare = $script:Compare
    notes          = $script:Notes
}

# ============================================================================
# 可视化报告
# ============================================================================

# --- SVG 提升图：TTFT / TPOT 相对直连基线的下降幅度，带赛事评分档位刻度 ---
#
# 这张图刻意放在报告最前面（结论横幅之下、用例矩阵之上）：它是唯一一张
# 直接回答"网关到底快了多少"的图，其余图回答的是"网关有没有按预期工作"。
function New-ImproveSvg {
    param($Compare)

    $plotX = 250.0; $plotW = 590.0; $barH = 28.0
    $blockH = 106.0; $topPad = 16.0
    $valX = $plotX + $plotW + 16.0
    # 高度按页脚行数留白（页脚最多 6 行：档位 / 压测配置 / 并发依赖 /
    # 样本构成 / 逐轮提升 / 逐轮解读）。
    $h = $topPad + $blockH * 2 + 110.0

    # 刻意只画两个指标：TTFT P99 与 TPOT 均值 —— 正是赛题的计分口径。
    # 不画中位数：直连面的 TTFT 是"快副本 / 慢副本"两档各半的混合分布，
    # 中位数正落在分界上，副本配比稍变就整片翻面（实测同一份代码跑出过
    # 203 ms 与 292 ms 两个中位数）。P99 与均值都取自 loadgen 自报值再池化，
    # 与正式压测同源。
    $metrics = @(
        [pscustomobject]@{
            name = 'TTFT 首 token 延迟（P99）'; val = [double]$Compare.ttft_drop_pct
            adv = 15.0; good = 30.0
            aLabel = '直连 P99'; bLabel = '网关 P99'
            a = [double]$Compare.direct.ttft_p99; b = [double]$Compare.gateway.ttft_p99
        }
        [pscustomobject]@{
            name = 'TPOT 逐 token 解码间隔（均值）'; val = [double]$Compare.tpot_drop_pct
            adv = 10.0; good = 20.0
            aLabel = '直连均值'; bLabel = '网关均值'
            a = [double]$Compare.direct.tpot_mean; b = [double]$Compare.gateway.tpot_mean
        }
    )

    # 量程下限固定 40%，保证 TTFT 优秀线（30%）始终落在图内；
    # 实际提升超过 40% 时向上取整到 10% 的整数倍，条形不会被截断。
    $maxScale = 40.0
    foreach ($m in $metrics) {
        if (-not [double]::IsNaN($m.val) -and $m.val -gt $maxScale) {
            $maxScale = [Math]::Ceiling($m.val / 10.0) * 10.0
        }
    }

    $lines = [System.Collections.Generic.List[string]]::new()
    $lines.Add("<svg viewBox='0 0 1060 $h' width='100%' role='img' aria-label='TTFT 与 TPOT 相对直连基线的提升'>")

    for ($i = 0; $i -lt $metrics.Count; $i++) {
        $m = $metrics[$i]
        $y0 = $topPad + $i * $blockH
        $barY = $y0 + 24.0

        $col = '#8b949e'; $tier = '低于进阶线'
        if ([double]::IsNaN($m.val)) { $col = '#8b949e'; $tier = '不可测' }
        elseif ($m.val -lt 0) { $col = '#f85149'; $tier = '反而变慢' }
        elseif ($m.val -ge $m.good) { $col = '#3fb950'; $tier = '达到优秀线' }
        elseif ($m.val -ge $m.adv) { $col = '#d29922'; $tier = '达到进阶线' }

        $lines.Add("<text x='0' y='$($y0 + 13)' fill='#e6edf3' font-size='13' font-weight='600'>$(ConvertTo-HtmlText $m.name)</text>")
        $lines.Add("<rect x='$plotX' y='$barY' width='$plotW' height='$barH' rx='4' fill='#21262d'/>")

        # 进阶线 / 优秀线。刻度线在条形上下各探出 6px，避免与填充色糊在一起。
        foreach ($tk in @($m.adv, $m.good)) {
            $tx = [Math]::Round($plotX + ($tk / $maxScale) * $plotW, 1)
            $lines.Add("<line x1='$tx' y1='$($barY - 6)' x2='$tx' y2='$($barY + $barH + 6)' stroke='#484f58' stroke-width='1.5' stroke-dasharray='3 3'/>")
            $lines.Add("<text x='$tx' y='$($barY + $barH + 17)' fill='#6e7681' font-size='11' text-anchor='middle'>$tk%</text>")
        }

        if (-not [double]::IsNaN($m.val)) {
            $filled = [Math]::Max(0.0, [Math]::Min(1.0, $m.val / $maxScale)) * $plotW
            if ($filled -ge 1) {
                $lines.Add("<rect x='$plotX' y='$barY' width='$(Format-Number $filled 'N1')' height='$barH' rx='4' fill='$col' opacity='0.9'/>")
            }
        }

        # 数值用 ↓/↑ 而不是负号：提升多少和退步多少一眼能分清。
        $vTxt = if ([double]::IsNaN($m.val)) { '-' }
        elseif ($m.val -lt 0) { "↑ $(Format-Number ([Math]::Abs($m.val)) 'N1')%" }
        else { "↓ $(Format-Number $m.val 'N1')%" }
        $lines.Add("<text x='$valX' y='$($barY + 21)' fill='$col' font-size='22' font-weight='700' font-family='ui-monospace,monospace'>$vTxt</text>")
        $lines.Add("<text x='$valX' y='$($barY + 39)' fill='$col' font-size='12'>$tier</text>")

        $cmpTxt = "$($m.aLabel) $(Format-Number $m.a 'N1') ms　→　$($m.bLabel) $(Format-Number $m.b 'N1') ms"
        $lines.Add("<text x='$plotX' y='$($y0 + 88)' fill='#8b949e' font-size='12.5'>$(ConvertTo-HtmlText $cmpTxt)</text>")
    }

    # 页脚刻意拆成多行：viewBox 之外的文字会被 SVG 视口裁掉，而中文字宽约等于字号，
    # 一行塞得下的信息量比直觉少得多。宁可多几行，也不要被裁成半句。
    $foot = [System.Collections.Generic.List[string]]::new()
    $foot.Add("虚线为赛事评分档位：TTFT 进阶 15% / 优秀 30%，TPOT 进阶 10% / 优秀 20%。")
    $foot.Add("真实并发压测：并发 $($Compare.concurrency)，每面 $($Compare.rounds) 轮 × $(Format-Number $Compare.requests 'N0') 条，两面回放同一条轨迹（重复率 50%）。")
    $foot.Add("提升幅度本身取决于并发度：同一份配置实测并发 12/24/48 对应 TPOT 提升 23%/45%/69%，所以上面的百分比要连同并发度一起读。")
    $foot.Add("样本：直连 $(Format-Number $Compare.direct.n 'N0') 条、网关 $(Format-Number $Compare.gateway.n 'N0') 条；TPOT 只统计真正经历了解码的请求 —— 命中精确缓存的回放只有单帧、没有解码期，本就不该进 TPOT。")

    $rp = @($Compare.rounds_pct)
    if ($rp.Count -gt 0) {
        $fmtPct = {
            param($v)
            if ([double]::IsNaN([double]$v)) { '-' } else { (Format-Number $v 'N1') + '%' }
        }
        $tT = (($rp | ForEach-Object { & $fmtPct $_.ttft_drop_pct }) -join ' / ')
        $tP = (($rp | ForEach-Object { & $fmtPct $_.tpot_drop_pct }) -join ' / ')
        $foot.Add("逐轮提升：TTFT $tT　　TPOT $tP")
        $foot.Add("TTFT 逐轮几乎落在同一个数上，可当结论；TPOT 会随后端请求的落点浮动，只宜当参考 —— 落点表见下方。")
    }

    $footY = $topPad + $blockH * 2 + 8
    for ($i = 0; $i -lt $foot.Count; $i++) {
        $lines.Add("<text x='0' y='$($footY + $i * 17)' fill='#6e7681' font-size='11.5'>$(ConvertTo-HtmlText $foot[$i])</text>")
    }
    $lines.Add('</svg>')
    return ($lines -join "`n")
}

function Get-CaseColor {
    param([string]$Result)
    switch ($Result) { 'PASS' { '#3fb950' } 'FAIL' { '#f85149' } default { '#d29922' } }
}

function Get-CacheColor {
    param([string]$Cache)
    switch ($Cache) {
        'HIT' { '#3fb950' }
        'MISS' { '#58a6ff' }
        'MERGED' { '#bc8cff' }
        'BYPASS' { '#d29922' }
        default { '#484f58' }
    }
}

function Format-Number {
    param($Value, [string]$Format = 'N1')
    if ($null -eq $Value) { return '-' }
    return ([double]$Value).ToString($Format, [System.Globalization.CultureInfo]::InvariantCulture)
}

function ConvertTo-HtmlText {
    param([string]$Text)
    if ($null -eq $Text) { return '' }
    return ($Text -replace '&', '&amp;' -replace '<', '&lt;' -replace '>', '&gt;' -replace '"', '&quot;')
}

# --- SVG 环形图：用 stroke-dasharray 精确切分，不需要手算圆弧路径 ---
function New-DonutSvg {
    param([hashtable]$Data, [int]$Size = 200)
    $total = 0
    foreach ($v in $Data.Values) { $total += [int]$v }
    $r = 64; $cx = 100; $cy = 100; $sw = 26
    $circ = 2 * [Math]::PI * $r
    $lines = [System.Collections.Generic.List[string]]::new()
    $lines.Add("<svg viewBox='0 0 200 200' width='$Size' height='$Size' role='img' aria-label='缓存决策分布'>")
    $lines.Add("<circle cx='$cx' cy='$cy' r='$r' fill='none' stroke='#21262d' stroke-width='$sw'/>")
    if ($total -gt 0) {
        $offset = 0.0
        foreach ($key in @('HIT', 'MISS', 'MERGED', 'BYPASS', '其他')) {
            if (-not $Data.ContainsKey($key)) { continue }
            $v = [int]$Data[$key]
            if ($v -le 0) { continue }
            $len = ($v / $total) * $circ
            $color = if ($key -eq '其他') { '#484f58' } else { Get-CacheColor $key }
            $dashLen = Format-Number $len 'N3'
            $dashGap = Format-Number ($circ - $len) 'N3'
            $dashOff = Format-Number (-$offset) 'N3'
            $lines.Add("<circle cx='$cx' cy='$cy' r='$r' fill='none' stroke='$color' stroke-width='$sw' stroke-dasharray='$dashLen $dashGap' stroke-dashoffset='$dashOff' transform='rotate(-90 $cx $cy)'/>")
            $offset += $len
        }
    }
    $lines.Add("<text x='100' y='94' text-anchor='middle' fill='#e6edf3' font-size='34' font-weight='700'>$total</text>")
    $lines.Add("<text x='100' y='116' text-anchor='middle' fill='#8b949e' font-size='12'>次缓存裁决</text>")
    $lines.Add('</svg>')
    return ($lines -join "`n")
}

# --- SVG 横向条形图 ---
function New-BarSvg {
    param([hashtable]$Data, [int]$BarH = 26, [int]$Gap = 10, [string]$Color = '#58a6ff')
    $keys = @($Data.Keys)
    if ($keys.Count -eq 0) { return "<p class='muted'>无数据</p>" }
    $max = 0; foreach ($k in $keys) { if ([int]$Data[$k] -gt $max) { $max = [int]$Data[$k] } }
    if ($max -le 0) { $max = 1 }
    $labelW = 96; $plotW = 520; $valW = 60
    $w = $labelW + $plotW + $valW
    $h = $keys.Count * ($BarH + $Gap) + $Gap
    $lines = [System.Collections.Generic.List[string]]::new()
    $lines.Add("<svg viewBox='0 0 $w $h' width='100%' height='$h' role='img' aria-label='后端分布'>")
    $y = $Gap
    foreach ($k in ($keys | Sort-Object)) {
        $v = [int]$Data[$k]
        $bw = [Math]::Max(2, ($v / $max) * $plotW)
        $lines.Add("<text x='0' y='$($y + 18)' fill='#8b949e' font-size='13' font-family='ui-monospace,monospace'>$(ConvertTo-HtmlText $k)</text>")
        $lines.Add("<rect x='$labelW' y='$y' width='$plotW' height='$BarH' rx='4' fill='#21262d'/>")
        $lines.Add("<rect x='$labelW' y='$y' width='$(Format-Number $bw 'N1')' height='$BarH' rx='4' fill='$Color'/>")
        $lines.Add("<text x='$($labelW + $plotW + 8)' y='$($y + 18)' fill='#e6edf3' font-size='13' font-family='ui-monospace,monospace'>$v</text>")
        $y += $BarH + $Gap
    }
    $lines.Add('</svg>')
    return ($lines -join "`n")
}

# --- SVG 延迟瀑布图：每个受测请求一行，深色为首 token 前，浅色为解码阶段 ---
function New-WaterfallSvg {
    param($Measures)
    $rows = @($Measures | Where-Object { $_.total_ms -gt 0 })
    if ($rows.Count -eq 0) { return "<p class='muted'>本次没有记录到延迟样本。</p>" }
    $maxTotal = 1.0
    foreach ($m in $rows) { if ($m.total_ms -gt $maxTotal) { $maxTotal = $m.total_ms } }
    $maxTotal = $maxTotal * 1.08

    $labelW = 168; $plotW = 640; $valW = 132
    $w = $labelW + $plotW + $valW
    $rowH = 24; $gap = 8
    $h = $rows.Count * ($rowH + $gap) + 34

    $lines = [System.Collections.Generic.List[string]]::new()
    $lines.Add("<svg viewBox='0 0 $w $h' width='100%' height='$h' role='img' aria-label='延迟瀑布图'>")

    # 刻度线
    for ($t = 0; $t -le 4; $t++) {
        $x = $labelW + ($plotW * $t / 4)
        $lines.Add("<line x1='$(Format-Number $x 'N1')' y1='18' x2='$(Format-Number $x 'N1')' y2='$($h - 8)' stroke='#21262d' stroke-width='1'/>")
        $lines.Add("<text x='$(Format-Number $x 'N1')' y='12' text-anchor='middle' fill='#6e7681' font-size='11'>$(Format-Number ($maxTotal * $t / 4) 'N0')ms</text>")
    }

    $y = 24
    foreach ($m in $rows) {
        $ttft = [double]$m.ttft_ms
        $tot = [double]$m.total_ms
        $cacheColor = Get-CacheColor $m.cache
        $lines.Add("<circle cx='5' cy='$($y + 12)' r='4' fill='$cacheColor'/>")
        $lines.Add("<text x='16' y='$($y + 16)' fill='#c9d1d9' font-size='12'>$(ConvertTo-HtmlText $m.label)</text>")
        $lines.Add("<rect x='$labelW' y='$y' width='$plotW' height='$rowH' rx='4' fill='#161b22'/>")

        if ($m.kind -eq 'stream' -and $ttft -gt 0 -and $ttft -lt $tot) {
            $w1 = ($ttft / $maxTotal) * $plotW
            $w2 = (($tot - $ttft) / $maxTotal) * $plotW
            $lines.Add("<rect x='$labelW' y='$y' width='$(Format-Number $w1 'N1')' height='$rowH' rx='4' fill='#1f6feb'/>")
            $lines.Add("<rect x='$(Format-Number ($labelW + $w1) 'N1')' y='$y' width='$(Format-Number $w2 'N1')' height='$rowH' rx='4' fill='#388bfd66'/>")
        } else {
            $wAll = ($tot / $maxTotal) * $plotW
            $lines.Add("<rect x='$labelW' y='$y' width='$(Format-Number $wAll 'N1')' height='$rowH' rx='4' fill='#1f6feb'/>")
        }

        $valText = if ($m.kind -eq 'stream') {
            "TTFT $(Format-Number $ttft 'N0') / 总 $(Format-Number $tot 'N0') ms"
        } else {
            "$(Format-Number $tot 'N0') ms"
        }
        $lines.Add("<text x='$($labelW + $plotW + 8)' y='$($y + 16)' fill='#8b949e' font-size='11' font-family='ui-monospace,monospace'>$(ConvertTo-HtmlText $valText)</text>")
        $y += $rowH + $gap
    }
    $lines.Add('</svg>')
    return ($lines -join "`n")
}

# 渲染是纯本地计算，出错不该掩盖已经跑出来的用例结论，所以单独兜底：
# 失败时打印出错行号，且仍然写出 report.json / requests.csv。
try {
$cacheCounts = @{ HIT = 0; MISS = 0; MERGED = 0; BYPASS = 0; 其他 = 0 }
foreach ($m in $script:Measures) {
    $k = [string]$m.cache
    if ($k -and $cacheCounts.ContainsKey($k)) { $cacheCounts[$k] = [int]$cacheCounts[$k] + 1 }
    elseif ($k) { $cacheCounts['其他'] = [int]$cacheCounts['其他'] + 1 }
}
$backendCounts = @{}
foreach ($m in $script:Measures) { if ($m.backend) { $backendCounts[$m.backend] = ([int]$backendCounts[$m.backend]) + 1 } }

$verdictClass = if ($fail -eq 0) { 'ok' } else { 'bad' }
$verdictText = if ($fail -eq 0) { "全部 $total 条用例通过" } else { "$fail 条用例未通过，共 $total 条" }
$verdictHint = if ($fail -eq 0) {
    "网关的接入层、错误契约、精确缓存、并发合并、路由分布与可观测性均按预期工作。"
} else {
    "请查看下方失败用例的「期望 / 实测」两列；失败用例的 id 与终端输出一一对应。"
}

$css = @'
* { box-sizing: border-box; }
body { margin: 0; background: #0e1116; color: #e6edf3;
  font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "Microsoft YaHei", "PingFang SC", sans-serif;
  font-size: 14px; line-height: 1.6; }
.wrap { max-width: 1180px; margin: 0 auto; padding: 32px 24px 72px; }
h1 { font-size: 26px; margin: 0 0 6px; letter-spacing: .5px; }
h2 { font-size: 15px; margin: 0 0 16px; color: #8b949e; font-weight: 600;
  text-transform: uppercase; letter-spacing: 1.2px; }
.sub { color: #8b949e; margin: 0 0 24px; font-size: 13px; }
.panel { background: #161b22; border: 1px solid #232a35; border-radius: 10px;
  padding: 20px 22px; margin: 0 0 20px; }
.tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 14px; margin-bottom: 20px; }
.tile { background: #161b22; border: 1px solid #232a35; border-radius: 10px; padding: 16px 18px; }
.tile .n { font-size: 30px; font-weight: 700; font-family: ui-monospace, "Cascadia Mono", Consolas, monospace; }
.tile .l { color: #8b949e; font-size: 12px; margin-top: 2px; }
.tile.pass .n { color: #3fb950; } .tile.fail .n { color: #f85149; }
.tile.skip .n { color: #d29922; } .tile.rate .n { color: #58a6ff; }
.verdict { border-radius: 10px; padding: 18px 22px; margin-bottom: 20px; border: 1px solid; }
.verdict.ok { background: #0d2818; border-color: #238636; }
.verdict.bad { background: #2d1214; border-color: #8b2c31; }
.verdict .t { font-size: 18px; font-weight: 700; margin-bottom: 4px; }
.verdict.ok .t { color: #3fb950; } .verdict.bad .t { color: #f85149; }
.verdict .h { color: #8b949e; font-size: 13px; }
.grid2 { display: grid; grid-template-columns: 320px 1fr; gap: 20px; align-items: start; }
@media (max-width: 900px) { .grid2 { grid-template-columns: 1fr; } }
.chips { display: flex; flex-wrap: wrap; gap: 7px; }
.chip { display: inline-flex; align-items: center; gap: 7px; padding: 5px 11px; border-radius: 999px;
  font-size: 12px; font-family: ui-monospace, "Cascadia Mono", Consolas, monospace;
  border: 1px solid; background: #0e1116; }
.chip .d { width: 7px; height: 7px; border-radius: 50%; flex: none; }
.chip.PASS { border-color: #238636; color: #7ee787; } .chip.PASS .d { background: #3fb950; }
.chip.FAIL { border-color: #8b2c31; color: #ff7b72; } .chip.FAIL .d { background: #f85149; }
.chip.SKIP { border-color: #7a5d10; color: #e3b341; } .chip.SKIP .d { background: #d29922; }
.group-name { font-size: 12px; color: #6e7681; margin: 14px 0 7px; letter-spacing: .6px; }
.group-name:first-child { margin-top: 0; }
table { width: 100%; border-collapse: collapse; font-size: 13px; }
th { text-align: left; color: #8b949e; font-weight: 600; font-size: 11px; letter-spacing: .8px;
  text-transform: uppercase; padding: 0 10px 8px 0; border-bottom: 1px solid #232a35; }
td { padding: 9px 10px 9px 0; border-bottom: 1px solid #1b2029; vertical-align: top; }
tr:last-child td { border-bottom: none; }
td.id { font-family: ui-monospace, "Cascadia Mono", Consolas, monospace; color: #8b949e; white-space: nowrap; }
td.st { white-space: nowrap; font-weight: 600; font-size: 12px; }
td.st.PASS { color: #3fb950; } td.st.FAIL { color: #f85149; } td.st.SKIP { color: #d29922; }
.mono { font-family: ui-monospace, "Cascadia Mono", Consolas, monospace; font-size: 12px; color: #8b949e; }
.muted { color: #6e7681; font-size: 13px; }
dl { margin: 0; display: grid; grid-template-columns: 168px 1fr; gap: 8px 16px; }
dt { color: #8b949e; font-size: 12px; } dd { margin: 0; font-family: ui-monospace, "Cascadia Mono", Consolas, monospace; font-size: 12px; word-break: break-all; }
pre { background: #0e1116; border: 1px solid #232a35; border-radius: 8px; padding: 14px 16px;
  overflow-x: auto; font-size: 12px; font-family: ui-monospace, "Cascadia Mono", Consolas, monospace; color: #c9d1d9; }
.legend { display: flex; gap: 18px; flex-wrap: wrap; margin-top: 14px; font-size: 12px; color: #8b949e; }
.legend span { display: inline-flex; align-items: center; gap: 7px; }
.legend i { width: 10px; height: 10px; border-radius: 3px; display: inline-block; }
.notes { margin: 0; padding-left: 20px; color: #8b949e; font-size: 13px; }
.notes li { margin-bottom: 6px; }
footer { margin-top: 32px; padding-top: 18px; border-top: 1px solid #232a35; color: #6e7681; font-size: 12px; }
'@

$sb = [System.Collections.Generic.List[string]]::new()
$sb.Add('<!DOCTYPE html>')
$sb.Add('<html lang="zh-CN"><head><meta charset="utf-8">')
$sb.Add('<meta name="viewport" content="width=device-width, initial-scale=1">')
$sb.Add('<title>MaaS 网关功能验证报告</title>')
$sb.Add("<style>`n$css`n</style></head><body><div class='wrap'>")

$sb.Add('<h1>MaaS 网关功能验证报告</h1>')
$sb.Add("<p class='sub'>端到端验收 · 生成于 $(ConvertTo-HtmlText $summary.generated_at) · 模型 <span class='mono'>$(ConvertTo-HtmlText $Model)</span> · 配置 <span class='mono'>$(ConvertTo-HtmlText $ConfigBaseName)</span></p>")

$sb.Add('<div class="tiles">')
foreach ($t in @(
        @{ c = 'pass'; n = $pass; l = '通过' },
        @{ c = 'fail'; n = $fail; l = '失败' },
        @{ c = 'skip'; n = $skip; l = '跳过' },
        @{ c = 'rate'; n = "$rate%"; l = '通过率' }
    )) {
    $sb.Add("<div class='tile $($t.c)'><div class='n'>$($t.n)</div><div class='l'>$($t.l)</div></div>")
}
$sb.Add('</div>')

$sb.Add("<div class='verdict $verdictClass'><div class='t'>$(ConvertTo-HtmlText $verdictText)</div><div class='h'>$(ConvertTo-HtmlText $verdictHint)</div></div>")

# --- TTFT / TPOT 提升（相对直连基线）---
# 放在结论横幅之后、用例矩阵之前：这是唯一直接回答"网关快了多少"的面板。
if ($null -ne $script:Compare -and $script:Compare.ok) {
    $c = $script:Compare
    $num = { param($v, $f) if ($null -eq $v -or [double]::IsNaN([double]$v)) { '-' } else { Format-Number $v $f } }
    $sb.Add("<div class='panel'><h2>TTFT / TPOT 提升（相对直连基线）</h2>")
    $sb.Add("<p class='muted'>真实并发压测：并发 <b>$($c.concurrency)</b>，每面 $($c.rounds) 轮 × $(& $num $c.requests 'N0') 条，两面回放同一条轨迹（loadgen，重复率 50%）。统计口径取赛题的 TTFT P99 与 TPOT 均值。</p>")
    $sb.Add((New-ImproveSvg $c))
    # 逐轮都列出来，而不是只报一个合计数：实验漂移要看得见。
    $sb.Add('<table><thead><tr><th>轮次</th><th>面</th><th>样本</th><th>缓存命中</th><th>TTFT P99</th><th>TPOT 均值</th><th>实际 QPS</th><th>派发迟到 P50</th><th>失败</th></tr></thead><tbody>')
    foreach ($row in $c.rounds_detail) {
        $faceTxt = if ($row.face -eq 'direct') { '直连基线' } else { '经过网关' }
        if (-not $row.ok) {
            $sb.Add("<tr><td>第 $($row.round) 轮</td><td>$(ConvertTo-HtmlText $faceTxt)</td><td class='mono' colspan='7'>本轮不可用（见产物目录 compare\ 下的日志）</td></tr>")
            continue
        }
        $sb.Add("<tr><td>第 $($row.round) 轮</td><td>$(ConvertTo-HtmlText $faceTxt)</td>" +
            "<td class='mono'>$(& $num $row.n 'N0')</td>" +
            "<td class='mono'>$(& $num $row.hit 'N0')</td>" +
            "<td class='mono'>$(& $num $row.ttft_p99 'N1') ms</td>" +
            "<td class='mono'>$(& $num $row.tpot_mean 'N2') ms</td>" +
            "<td class='mono'>$(& $num $row.qps 'N1')</td>" +
            "<td class='mono'>$(& $num $row.lag_p50 'N1') ms</td>" +
            "<td class='mono'>$(& $num $row.failed 'N0')</td></tr>")
    }
    $sb.Add('</tbody></table>')

    # 后端落点表：TPOT 的提升幅度完全由它决定，所以必须和数字放在一起，
    # 否则读者只能看到一个孤立百分比，无法判断它是机制带来的还是抽样噪声。
    $sb.Add("<h3 style='font-size:13px;margin:22px 0 10px;color:#8b949e'>请求落点（TPOT 幅度的解释变量）</h3>")
    $sb.Add('<table><thead><tr><th>面</th><th>落点</th><th>条数</th><th>占该面</th></tr></thead><tbody>')
    foreach ($grp in @(
            [pscustomobject]@{ label = '直连基线'; data = $c.direct.backends; total = $c.direct.n }
            [pscustomobject]@{ label = '经过网关'; data = $c.gateway.backends; total = $c.gateway.n }
        )) {
        foreach ($k in @($grp.data.Keys | Sort-Object)) {
            $v = [int]$grp.data[$k]
            $pct = if ($grp.total -gt 0) { 100.0 * $v / $grp.total } else { 0.0 }
            $sb.Add("<tr><td>$(ConvertTo-HtmlText $grp.label)</td><td class='mono'>$(ConvertTo-HtmlText $k)</td>" +
                "<td class='mono'>$v</td><td class='mono'>$(& $num $pct 'N1')%</td></tr>")
        }
    }
    $sb.Add('</tbody></table>')
    $sb.Add("<p class='muted'>网关面的 TPOT 提升幅度完全由「后端请求里较快的那个副本占了多少」决定：本脚本拉起的 mock-a 解码 8 ms/token、mock-b 14 ms/token，直连面在两者之间轮询（基线均值约 11 ms），网关面的后端请求则按代价函数偏向 mock-a。命中精确缓存的那部分不经过后端、也不产生解码，因此不参与 TPOT 统计。</p>")
    $sb.Add("<p class='muted'>两面回放的是同一条轨迹（loadgen 生成一次、两面复用）；每轮进入网关面前都清空一次精确缓存，两面都从冷态开始；逐轮交换两面顺序，抵消「谁先跑谁占便宜」。</p>")
    $sb.Add("<p class='muted'>为什么用并发压测而不是逐条串行发请求：串行请求的在途数恒为 1，永远越不过后端性能拐点（本脚本的 mock 在在途超过 6 之后开始退化），两面的 TPOT 都停在空载值上，剩下的差异只有「这条落在快副本还是慢副本」，纯粹是抽样噪声 —— 实测同一份代码在串行口径下的 TPOT 提升在 4.9% ~ 22.8% 之间乱跳。真实并发才能把后端推过拐点，让路由决策产生可测量的差别。</p>")
    $sb.Add("<p class='muted'>为什么报 TTFT P99 而不是中位数：直连面的 TTFT 是「快副本 / 慢副本」两档各半的混合分布，中位数正落在分界上，副本配比稍变就整片翻面（实测同一份代码跑出过 203 ms 与 292 ms 两个中位数）。P99 与均值都取自 loadgen 自报值再池化，与正式压测同源。</p>")
    $sb.Add("<p class='muted'>本节数字不是决赛计分结果：并发度、轨迹长度、后端参数都与正式跑测不同，正式数字见交付材料。</p>")
    $sb.Add('</div>')
} elseif ($null -ne $script:Compare) {
    $sb.Add("<div class='panel'><h2>TTFT / TPOT 提升（相对直连基线）</h2><p class='muted'>$(ConvertTo-HtmlText $script:Compare.reason)</p></div>")
}

# --- 用例矩阵 ---
$sb.Add('<div class="panel"><h2>用例矩阵</h2>')
$groups = @($script:Cases | Select-Object -ExpandProperty group -Unique)
foreach ($g in $groups) {
    $sb.Add("<div class='group-name'>$(ConvertTo-HtmlText $g)</div><div class='chips'>")
    foreach ($c in ($script:Cases | Where-Object { $_.group -eq $g })) {
        $tip = ConvertTo-HtmlText ("$($c.id) · $($c.name)")
        $sb.Add("<span class='chip $($c.result)' title='$tip'><span class='d'></span>$($c.id) $($c.result)</span>")
    }
    $sb.Add('</div>')
}
$sb.Add('</div>')

# --- 缓存分布 + 后端分布 ---
$sb.Add('<div class="panel"><h2>缓存裁决与后端分布</h2><div class="grid2">')
$sb.Add('<div>')
$sb.Add((New-DonutSvg -Data $cacheCounts -Size 200))
$sb.Add("<div class='legend'>")
foreach ($k in @('HIT', 'MISS', 'MERGED', 'BYPASS', '其他')) {
    $v = [int]$cacheCounts[$k]
    if ($v -le 0 -and $k -eq '其他') { continue }
    $col = if ($k -eq '其他') { '#484f58' } else { Get-CacheColor $k }
    $sb.Add("<span><i style='background:$col'></i>$k · $v</span>")
}
$sb.Add('</div></div>')
$sb.Add('<div>')
if ($backendCounts.Count -gt 0) { $sb.Add((New-BarSvg -Data $backendCounts)) }
else { $sb.Add("<p class='muted'>本次没有记录到带 X-Backend-Id 的采样点。</p>") }
$sb.Add("<p class='muted' style='margin-top:14px'>条形为各后端实例实际承接的受测请求数。缓存命中不经过后端，因此不计入。</p>")
$sb.Add('</div></div></div>')

# --- 瀑布图 ---
$sb.Add('<div class="panel"><h2>延迟瀑布图</h2>')
$sb.Add((New-WaterfallSvg -Measures $script:Measures))
$sb.Add("<div class='legend'>")
$sb.Add("<span><i style='background:#1f6feb'></i>首 token 前（流式为 TTFT）</span>")
$sb.Add("<span><i style='background:#388bfd66'></i>解码阶段（流式）</span>")
$sb.Add("<span><i style='background:#3fb950;border-radius:50%'></i>缓存命中</span>")
$sb.Add("<span><i style='background:#58a6ff;border-radius:50%'></i>未命中</span>")
$sb.Add("<span><i style='background:#d29922;border-radius:50%'></i>绕过缓存</span>")
$sb.Add('</div></div>')

# --- 明细表 ---
$sb.Add('<div class="panel"><h2>用例明细</h2><table>')
$sb.Add('<thead><tr><th style="width:56px">ID</th><th style="width:58px">结果</th><th>用例</th><th style="width:34%">实测</th></tr></thead><tbody>')
foreach ($c in $script:Cases) {
    $sb.Add("<tr><td class='id'>$(ConvertTo-HtmlText $c.id)</td><td class='st $($c.result)'>$($c.result)</td>")
    $sb.Add("<td>$(ConvertTo-HtmlText $c.name)</td>")
    $detail = if ($c.actual) { ConvertTo-HtmlText $c.actual } else { '' }
    if ($c.result -eq 'FAIL' -and $c.expected) {
        $detail = "<span class='mono'>期望 " + (ConvertTo-HtmlText $c.expected) + "</span><br>" + $detail
    }
    $sb.Add("<td class='mono'>$detail</td></tr>")
}
$sb.Add('</tbody></table></div>')

# --- 环境 ---
$sb.Add('<div class="panel"><h2>运行环境</h2><dl>')
foreach ($kv in @(
        @('配置文件', $Config),
        @('配置 sha256', $ConfigSha),
        @('网关 exe sha256', $GatewaySha),
        @('本次脚本 sha256', $summary.script_sha256),
        @('网关地址', $Base),
        @('模型', $Model),
        @('API Key', $summary.api_key_masked),
        @('运行模式', $(if ($Attach) { '连接既有服务（-Attach）' } else { '脚本自行启停服务' })),
        @('能力探测', "admin_api_keys=$HasAdminKeys / allow_admin_with_api_key=$AllowAdminWithApiKey / l3=$L3Enabled")
    )) {
    $sb.Add("<dt>$(ConvertTo-HtmlText $kv[0])</dt><dd>$(ConvertTo-HtmlText $kv[1])</dd>")
}
$sb.Add('</dl></div>')

# --- 复现 ---
$sb.Add('<div class="panel"><h2>复现命令</h2>')
$reproArgs = @('pwsh -File tests/gateway-visual-test.ps1')
if ($Config -ne (Join-Path $RepoRoot 'config/config.nogate.yaml')) { $reproArgs += " -Config $ConfigBaseName" }
if ($Attach) { $reproArgs += " -Attach -Base $Base" }
if ($SkipBuild) { $reproArgs += ' -SkipBuild' }
$sb.Add("<pre>$(ConvertTo-HtmlText ($reproArgs -join ''))</pre>")
$sb.Add("<p class='muted'>脚本自己拉起 mock-a / mock-b / mock-c（mock-c 以 -down 启动用于故障注入）与网关，跑完自动停止并释放端口。加 -Attach 可连已经在跑的服务，此时不启停任何进程。</p>")
$sb.Add('</div>')

# --- 说明 ---
if ($script:Notes.Count -gt 0) {
    $sb.Add('<div class="panel"><h2>本次运行的说明</h2><ul class="notes">')
    foreach ($n in $script:Notes) { $sb.Add("<li>$(ConvertTo-HtmlText $n)</li>") }
    $sb.Add('</ul></div>')
}

$sb.Add("<footer>由 tests/gateway-visual-test.ps1 生成 · 同批数据见 report.json 与 requests.csv · 报告内联 SVG，无外部依赖，可离线打开</footer>")
$sb.Add('</div></body></html>')

$htmlPath = Join-Path $OutDir 'report.html'
($sb -join "`n") | Set-Content -Encoding UTF8 -NoNewline $htmlPath
} catch {
    Write-Host "`n[警告] 可视化报告渲染失败：$($_.Exception.Message)" -ForegroundColor Yellow
    Write-Host "       出错位置 第 $($_.InvocationInfo.ScriptLineNumber) 行: $($_.InvocationInfo.Line.Trim())" -ForegroundColor DarkGray
    Write-Host "       用例结论不受影响，report.json 与 requests.csv 仍会写出。" -ForegroundColor DarkGray
    Add-Note "可视化报告渲染失败：$($_.Exception.Message)（第 $($_.InvocationInfo.ScriptLineNumber) 行）。"
    $htmlPath = '(未生成)'
}

$reportData = $summary
$reportData | ConvertTo-Json -Depth 8 | Set-Content -Encoding UTF8 (Join-Path $OutDir 'report.json')

Write-Host "`n产物目录: $OutDir" -ForegroundColor Cyan
Write-Host "   report.html  可视化报告（单文件，可离线打开）"
Write-Host "   report.json  机器可读数据"
Write-Host "   requests.csv 逐请求实测值"
Write-Host "   services/    本次服务日志"
Write-Host "`n报告: $htmlPath" -ForegroundColor Green

if ($Open) { Start-Process $htmlPath }

if ($fail -gt 0) { exit 1 }
exit 0
