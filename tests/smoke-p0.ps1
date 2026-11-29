# P0 冒烟测试：验证网关最小闭环的 8 条关键用例。
#
# 用法：
#   1. 先启动 3 个 mock 后端（9001/9002/9003）与网关（8080）
#   2. pwsh -File tests/smoke-p0.ps1
#
# 退出码 0 表示全部通过，非 0 表示存在失败用例。

$ErrorActionPreference = 'Stop'

# --- 跨设备路径规则（对应 docs/governance/path-and-naming-standard.md）---
# 产物目录只从绝对路径来源获得，不使用相对路径或当前工作目录。
$ConfigDir = Join-Path (Split-Path -Parent $PSScriptRoot) 'config'
if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_ARTIFACTS_ROOT)) { throw "MAAS_GATEWAY_ARTIFACTS_ROOT 必须是绝对路径: $env:MAAS_GATEWAY_ARTIFACTS_ROOT" }
$ArtifactsDir = if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT) {
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_ARTIFACTS_ROOT)
} else {
    Join-Path (Split-Path -Parent $PSScriptRoot) 'artifacts'
}

$Base = if ($env:GATEWAY_BASE) { $env:GATEWAY_BASE } else { 'http://127.0.0.1:8080' }
$Key  = if ($env:GATEWAY_KEY)  { $env:GATEWAY_KEY }  else { 'sk-dev-local-only' }
$Model = if ($env:GATEWAY_MODEL) { $env:GATEWAY_MODEL } else { 'qwen2.5-14b-instruct' }

$pass = 0
$fail = 0
$results = @()

function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) {
        $script:pass++
        Write-Host ("  [PASS] {0}" -f $name) -ForegroundColor Green
    } else {
        $script:fail++
        Write-Host ("  [FAIL] {0} -> {1}" -f $name, $detail) -ForegroundColor Red
    }
    $script:results += [pscustomobject]@{ case = $name; ok = $ok; detail = $detail }
}

function Post([string]$path, $body, [hashtable]$headers) {
    $params = @{ Uri = "$Base$path"; Method = 'POST'; TimeoutSec = 120 }
    if ($null -ne $body) {
        $params.ContentType = 'application/json'
        $params.Body = ($body | ConvertTo-Json -Depth 10 -Compress)
    }
    if ($headers) { $params.Headers = $headers }
    try {
        $resp = Invoke-WebRequest @params
        return @{ status = [int]$resp.StatusCode; body = $resp.Content; headers = $resp.Headers }
    } catch {
        $er = $_.Exception.Response
        $eh = if ($er) { $er.Headers } else { @{} }
        return @{ status = (Get-ErrStatus $_); body = (Get-ErrBody $_); headers = $eh }
    }
}

# PowerShell 7 底层是 HttpClient：错误响应必须用 HttpResponseMessage 读取，
# 不能用 .NET Framework 时代的 GetResponseStream()。
function Get-ErrBody($err) {
    # PowerShell 7 把响应体放在 ErrorDetails.Message 里，优先取它；
    # 老版本 .NET Framework 语义下才需要从 Response 流里读。
    if ($null -ne $err.ErrorDetails -and $err.ErrorDetails.Message) {
        return [string]$err.ErrorDetails.Message
    }
    $resp = $err.Exception.Response
    if ($null -eq $resp) { return $err.Exception.Message }
    try {
        if ($resp -is [System.Net.Http.HttpResponseMessage]) {
            return [string]$resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        }
        $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
        return [string]$sr.ReadToEnd()
    } catch { return $err.Exception.Message }
}

function Get-ErrStatus($err) {
    $resp = $err.Exception.Response
    if ($null -eq $resp) { return 0 }
    return [int]$resp.StatusCode
}

# 响应头在 PowerShell 7 中可能是数组（同名头多次出现时），统一取首个值。
function Get-HeaderValue($headers, [string]$name) {
    if ($null -eq $headers) { return $null }
    $v = $headers[$name]
    if ($null -eq $v) { return $null }
    if ($v -is [array]) { return [string]$v[0] }
    return [string]$v
}

$authHeader = @{ Authorization = "Bearer $Key" }

# 本套测试验证的是"接入层与选点"，不是缓存。因此所有请求都带上
# X-Cache-Control: no-cache 显式绕过缓存。
#
# 为什么必须这样做：缓存命中时响应直接来自网关，不经过后端，
# 因此不会有 X-Backend-Id 头，也无从验证"流量是否分布到两个实例"。
# 若不绕过，随着缓存命中率上升，第 8 条用例会随机失败——
# 那不是缺陷，而是两套测试的验证目标不同。
$authHeader['X-Cache-Control'] = 'no-cache'

$chatBody = @{
    model = $Model
    messages = @(@{ role = 'user'; content = '用一句话解释什么是 MaaS 网关。' })
    temperature = 0
    max_tokens = 32
}

Write-Host "`n=== P0 冒烟测试 @ $Base  model=$Model ===" -ForegroundColor Cyan

# --- 用例 1：缺少 API Key 必须 401 ---
Write-Host "`n[1] 鉴权：缺少 API Key" -ForegroundColor Yellow
$r = Post '/v1/chat/completions' $chatBody @{}
Check '缺少 Key 返回 401' ($r.status -eq 401) "实际 $($r.status): $($r.body)"

# --- 用例 2：错误 API Key 必须 401 ---
Write-Host "`n[2] 鉴权：错误 API Key" -ForegroundColor Yellow
$r = Post '/v1/chat/completions' $chatBody @{ Authorization = 'Bearer sk-wrong-key' }
Check '错误 Key 返回 401' ($r.status -eq 401) "实际 $($r.status): $($r.body)"

# --- 用例 3：非法 JSON 必须 400 ---
Write-Host "`n[3] 参数校验：非法 JSON" -ForegroundColor Yellow
try {
    $r = Invoke-WebRequest -Uri "$Base/v1/chat/completions" -Method POST -Headers $authHeader `
        -ContentType 'application/json' -Body '{not-json' -TimeoutSec 30
    $st = [int]$r.StatusCode; $bd = $r.Content
} catch {
    $st = Get-ErrStatus $_; $bd = Get-ErrBody $_
}
Check '非法 JSON 返回 400' ($st -eq 400) "实际 $st"
Check '错误体符合 OpenAI 格式' ($bd -match '"error"' -and $bd -match '"type"') "体: $bd"

# --- 用例 4：未注册模型必须 404 ---
Write-Host "`n[4] 参数校验：未注册模型" -ForegroundColor Yellow
$r = Post '/v1/chat/completions' @{ model = 'gpt-does-not-exist'; messages = @(@{ role='user'; content='hi' }) } $authHeader
Check '未注册模型返回 404' ($r.status -eq 404) "实际 $($r.status): $($r.body)"

# --- 用例 5：缺少 messages 必须 400 ---
Write-Host "`n[5] 参数校验：缺少 messages" -ForegroundColor Yellow
$r = Post '/v1/chat/completions' @{ model = $Model } $authHeader
Check '缺少 messages 返回 400' ($r.status -eq 400) "实际 $($r.status): $($r.body)"

# --- 用例 6：非流式正常返回 ---
Write-Host "`n[6] 非流式请求" -ForegroundColor Yellow
$sw = [System.Diagnostics.Stopwatch]::StartNew()
$r = Post '/v1/chat/completions' $chatBody $authHeader
$sw.Stop()
$okJson = $false; $usageOk = $false; $backendId = $null
if ($r.status -eq 200) {
    try {
        $j = $r.body | ConvertFrom-Json
        $okJson = ($j.object -eq 'chat.completion') -and $j.choices.Count -ge 1 -and $j.choices[0].message.content.Length -gt 0
        $usageOk = ($null -ne $j.usage) -and ($j.usage.total_tokens -gt 0)
        $backendId = Get-HeaderValue $r.headers 'X-Backend-Id'
    } catch { $okJson = $false }
}
Check '非流式 200 且响应体结构正确' $okJson "status=$($r.status) body=$($r.body.Substring(0, [Math]::Min(200, $r.body.Length)))"
Check 'usage 字段完整' $usageOk 'usage 缺失或为 0'
Check '响应头回传 X-Backend-Id' ($null -ne $backendId) "headers=$($r.headers.Keys -join ',')"
Write-Host ("       耗时 {0:N0} ms, backend={1}" -f $sw.Elapsed.TotalMilliseconds, $backendId)

# --- 用例 7：流式请求，验证 TTFT 远小于总时长（证明未做整体缓冲）---
Write-Host "`n[7] 流式请求（关键：TTFT 必须远小于总时长）" -ForegroundColor Yellow
$sw = [System.Diagnostics.Stopwatch]::StartNew()
$chunks = 0
$ttftMs = -1
$sawDone = $false
$firstContent = $null
try {
    $handler = New-Object System.Net.Http.HttpClientHandler
    $handler.AutomaticDecompression = [System.Net.DecompressionMethods]::None
    $client = New-Object System.Net.Http.HttpClient($handler)
    $client.Timeout = [TimeSpan]::FromSeconds(120)

    $streamBody = @{
        model = $Model
        messages = @(@{ role = 'user'; content = '请分点说明智能路由的三种策略。' })
        stream = $true
        max_tokens = 24
    } | ConvertTo-Json -Depth 10 -Compress

    $reqMsg = New-Object System.Net.Http.HttpRequestMessage([System.Net.Http.HttpMethod]::Post, "$Base/v1/chat/completions")
    $reqMsg.Headers.Add('Authorization', "Bearer $Key")
    $reqMsg.Content = New-Object System.Net.Http.StringContent($streamBody, [System.Text.Encoding]::UTF8, 'application/json')

    # ResponseHeadersRead 是关键：不能用默认的 ResponseContentRead，
    # 否则 HttpClient 会把整个流缓冲完再返回，就测不出真实的 TTFT 了。
    $respMsg = $client.SendAsync($reqMsg, [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).GetAwaiter().GetResult()
    $stream = $respMsg.Content.ReadAsStreamAsync().GetAwaiter().GetResult()
    $sr = New-Object System.IO.StreamReader($stream)

    while ($null -ne ($line = $sr.ReadLine())) {
        if ($line.StartsWith('data: ')) {
            $payload = $line.Substring(6)
            if ($ttftMs -lt 0) {
                $ttftMs = $sw.Elapsed.TotalMilliseconds
                $firstContent = $payload
            }
            if ($payload -eq '[DONE]') { $sawDone = $true; break }
            if ($payload.Trim().Length -gt 0) { $chunks++ }
        }
    }
    $sr.Close(); $stream.Close(); $respMsg.Dispose(); $client.Dispose()
} catch {
    Write-Host "        流式请求异常: $($_.Exception.Message)" -ForegroundColor Red
}
$sw.Stop()
$totalMs = $sw.Elapsed.TotalMilliseconds
Check '收到 [DONE] 结束标记' $sawDone '未收到 [DONE]'
Check '收到多个 SSE 数据块' ($chunks -ge 3) "chunks=$chunks"
Check 'TTFT 显著小于总时长（未被整体缓冲）' ($ttftMs -gt 0 -and $ttftMs -lt ($totalMs * 0.7)) ("ttft={0:N0}ms total={1:N0}ms" -f $ttftMs, $totalMs)
Write-Host ("       TTFT={0:N0} ms  总时长={1:N0} ms  chunks={2}" -f $ttftMs, $totalMs, $chunks)

# --- 用例 8：加权轮询确实把流量分到了不同实例 ---
Write-Host "`n[8] 选点：8 次请求应命中两个不同实例" -ForegroundColor Yellow
$seen = @{}
$dynamicRouting = $false
$selectedOk = 0
for ($i = 0; $i -lt 8; $i++) {
    $r = Post '/v1/chat/completions' $chatBody $authHeader
    $bid = Get-HeaderValue $r.headers 'X-Backend-Id'
    if (Get-HeaderValue $r.headers 'X-Route-Strategy') { $dynamicRouting = $true }
    if ($r.status -eq 200 -and $bid) { $selectedOk++ }
    if ($bid) { $seen[$bid] = ($seen[$bid] + 1) }
}
if ($dynamicRouting) {
    Check '动态路由请求均成功且有实际选点' ($selectedOk -eq 8) "成功且有选点 $selectedOk / 8；动态策略不承诺均分异构实例"
} else {
    Check '轮询流量分布到 2 个实例' ($seen.Keys.Count -eq 2) ("distribution=" + (($seen.GetEnumerator() | ForEach-Object { "$($_.Key):$($_.Value)" }) -join ', '))
}
Write-Host ("       分布: " + (($seen.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', '))

# --- 汇总 ---
Write-Host "`n=== 汇总 ===" -ForegroundColor Cyan
Write-Host ("  通过 {0} / 失败 {1}" -f $pass, $fail) -ForegroundColor $(if ($fail -eq 0) { 'Green' } else { 'Red' })

$outDir = $ArtifactsDir
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
$results | ConvertTo-Json -Depth 5 | Set-Content -Encoding UTF8 (Join-Path $outDir 'smoke-p0-result.json')

if ($fail -gt 0) { exit 1 }
exit 0
