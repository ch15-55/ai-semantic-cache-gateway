# 评审演示冒烟检查：验证「评审默认入口」起好的网关确实能完成真实请求。
#
# 用法（网关已按 deploy/README.md 的评审入口启动后）：
#   pwsh -File tests/review-smoke.ps1
#   pwsh -File tests/review-smoke.ps1 -Base http://127.0.0.1:18090
#
# 退出码 0 表示全部通过，非 0 表示存在失败用例。
#
# 覆盖的 6 件事（与评审要能回答的问题一一对应）：
#   1. 网关存活（/healthz）
#   2. 鉴权失败按契约返回错误（401 / authentication_error）
#   3. 合法鉴权能拿到模型列表
#   4. 一个非流式 chat 请求正常完成
#   5. 一个流式 chat 请求拿到**有效正文并正常结束**（读到 data: [DONE]）
#   6. 一组符合缓存契约的重复请求产生**真实命中证据**（X-Cache-Status + 分层计数）
#
# ⚠️ 本脚本验证的是**功能**，不是性能：
#   后端是 M13 的 Mock，返回正文是**仿真输出**；响应耗时是仿真时延，
#   不得当作真实模型性能。默认评审入口**关闭 L3**，因此第 6 条验证的是
#   L1/L2 **精确**缓存命中，**不是**语义缓存命中。
#
# 跨设备路径规则：本脚本只发 HTTP 请求，不依赖当前工作目录，也不读仓库内文件。

[CmdletBinding()]
param(
    [string]$Base = $(if ($env:REVIEW_BASE_URL) { $env:REVIEW_BASE_URL } else { 'http://127.0.0.1:18090' }),
    [string]$ApiKey = $(if ($env:REVIEW_API_KEY) { $env:REVIEW_API_KEY } else { 'sk-review-demo' }),
    [string]$AdminKey = $(if ($env:REVIEW_ADMIN_KEY) { $env:REVIEW_ADMIN_KEY } else { 'sk-review-admin-only' }),
    [string]$Model = 'qwen2.5-14b-instruct'
)

$ErrorActionPreference = 'Stop'

$pass = 0
$fail = 0

function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) {
        $script:pass++
        Write-Host ("  [PASS] {0}" -f $name) -ForegroundColor Green
    } else {
        $script:fail++
        Write-Host ("  [FAIL] {0} -> {1}" -f $name, $detail) -ForegroundColor Red
    }
}

# PowerShell 7 底层是 HttpClient：错误响应必须用 HttpResponseMessage 读取，
# 不能用 .NET Framework 时代的 GetResponseStream()。
function Get-ErrBody($err) {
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

function Invoke-Raw([string]$method, [string]$path, $body, [hashtable]$headers) {
    $params = @{ Uri = "$Base$path"; Method = $method; TimeoutSec = 60 }
    if ($null -ne $body) {
        $params.ContentType = 'application/json'
        $params.Body = ($body | ConvertTo-Json -Depth 10 -Compress)
    }
    if ($headers) { $params.Headers = $headers }
    try {
        $resp = Invoke-WebRequest @params
        return @{ status = [int]$resp.StatusCode; body = [string]$resp.Content; headers = $resp.Headers }
    } catch {
        return @{ status = (Get-ErrStatus $_); body = (Get-ErrBody $_); headers = @{} }
    }
}

$auth = @{ Authorization = "Bearer $ApiKey" }
$admin = @{ Authorization = "Bearer $AdminKey" }

Write-Host "`n=== 评审演示冒烟检查 @ $Base  model=$Model ===" -ForegroundColor Cyan
Write-Host "    （Mock 仿真输出；默认评审入口 L3 关闭，缓存命中是 L1/L2 精确命中）"

# --- 1. 网关存活 ---
Write-Host "`n[1] 网关存活" -ForegroundColor Yellow
$r = Invoke-Raw 'GET' '/healthz' $null @{}
$healthOk = $r.status -eq 200
$healthDetail = "HTTP $($r.status): $($r.body)"
if ($healthOk) {
    try {
        $parsed = $r.body | ConvertFrom-Json
        $healthDetail = "HTTP 200 status=$($parsed.status)"
    } catch { $healthDetail = "HTTP 200 body=$($r.body)" }
}
Check 'GET /healthz 返回 200' $healthOk $healthDetail

if ($r.status -ne 200) {
    Write-Host "`n网关未就绪，后续用例不再执行。请先确认容器已启动：" -ForegroundColor Red
    Write-Host "  docker compose -f deploy/docker-compose.review.yml ps" -ForegroundColor Red
    Write-Host "  docker compose -f deploy/docker-compose.review.yml logs gateway" -ForegroundColor Red
    exit 1
}

# --- 2. 鉴权失败必须按契约报错 ---
Write-Host "`n[2] 鉴权失败" -ForegroundColor Yellow
$r = Invoke-Raw 'GET' '/v1/models' $null @{ Authorization = 'Bearer sk-wrong-key' }
$authType = $null
try { $authType = ($r.body | ConvertFrom-Json).error.type } catch { $authType = $null }
Check '错误 Key 返回 401' ($r.status -eq 401) "实际 $($r.status): $($r.body)"
Check '错误响应 type=authentication_error' ($authType -eq 'authentication_error') "实际 type=$authType"

# --- 3. 合法鉴权拿模型列表 ---
Write-Host "`n[3] 模型列表" -ForegroundColor Yellow
$r = Invoke-Raw 'GET' '/v1/models' $null $auth
$modelIds = @()
try { $modelIds = @($r.body | ConvertFrom-Json).data | ForEach-Object { $_.id } } catch { $modelIds = @() }
Check 'GET /v1/models 返回 200' ($r.status -eq 200) "实际 $($r.status): $($r.body)"
Check ("模型列表含 $Model") ($modelIds -contains $Model) "实际: $($modelIds -join ', ')"

# --- 3b. 管理密钥与业务密钥分离（api.md 的契约）---
# /admin/* 只认 admin_api_keys；用业务密钥调用必须是 403 admin_forbidden。
Write-Host "`n[3b] 管理密钥与业务密钥分离" -ForegroundColor Yellow
$r = Invoke-Raw 'GET' '/admin/models' $null $admin
Check '管理密钥可访问 /admin/models' ($r.status -eq 200) "实际 $($r.status): $($r.body)"
$r = Invoke-Raw 'GET' '/admin/models' $null $auth
$adminCode = $null
try { $adminCode = ($r.body | ConvertFrom-Json).error.code } catch { $adminCode = $null }
Check '业务密钥访问 /admin/models 返回 403' ($r.status -eq 403) "实际 $($r.status): $($r.body)"
Check '错误码为 admin_forbidden' ($adminCode -eq 'admin_forbidden') "实际 code=$adminCode"

# --- 4. 非流式 chat ---
Write-Host "`n[4] 非流式 chat 请求" -ForegroundColor Yellow
# 提示词带随机后缀：保证本次运行的第一条请求一定是 MISS，
# 否则上一次运行留下的缓存条目会让"首次即 MISS"这条断言误判为失败。
$nonce = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
$plainBody = @{
    model = $Model
    messages = @(@{ role = 'user'; content = "评审非流式演示 #$nonce" })
    temperature = 0
    max_tokens = 32
}
$r = Invoke-Raw 'POST' '/v1/chat/completions' $plainBody $auth
$content = $null
try { $content = ($r.body | ConvertFrom-Json).choices[0].message.content } catch { $content = $null }
Check '非流式 chat 返回 200' ($r.status -eq 200) "实际 $($r.status): $($r.body)"
Check '非流式 chat 有非空正文' (-not [string]::IsNullOrWhiteSpace([string]$content)) "content=$content"
$cacheStatus1 = Get-HeaderValue $r.headers 'X-Cache-Status'
Check '首次请求缓存状态为 MISS' ($cacheStatus1 -eq 'MISS') "实际 X-Cache-Status=$cacheStatus1"

# --- 5. 流式 chat：必须拿到有效正文并正常结束 ---
Write-Host "`n[5] 流式 chat 请求" -ForegroundColor Yellow
$streamBody = @{
    model = $Model
    messages = @(@{ role = 'user'; content = "评审流式演示 #$nonce" })
    temperature = 0
    max_tokens = 32
    stream = $true
}
$r = Invoke-Raw 'POST' '/v1/chat/completions' $streamBody $auth
$body = [string]$r.body
Check '流式 chat 返回 200' ($r.status -eq 200) "实际 $($r.status): $($body.Substring(0, [Math]::Min(300, $body.Length)))"

# 逐个 data: 事件取 content，拼出正文。
# 判定标准是「有非空正文」且「读到 [DONE]」——只看 HTTP 200 不算数：
# 一个只发了 role 块就断流的响应同样是 200。
$streamText = ''
$chunkCount = 0
foreach ($line in ($body -split "`n")) {
    $trimmed = $line.Trim()
    if (-not $trimmed.StartsWith('data:')) { continue }
    $data = $trimmed.Substring(5).Trim()
    if ($data -eq '[DONE]') { continue }
    if ($data -eq '') { continue }
    $chunkCount++
    try {
        $obj = $data | ConvertFrom-Json
        $delta = $obj.choices[0].delta.content
        if (-not [string]::IsNullOrEmpty([string]$delta)) { $streamText += [string]$delta }
    } catch { }
}
Check '流式响应含多个 SSE 数据块' ($chunkCount -ge 1) "数据块数=$chunkCount"
Check '流式响应有非空正文' (-not [string]::IsNullOrWhiteSpace($streamText)) "正文长度=$($streamText.Length)"
Check '流式响应以 data: [DONE] 正常结束' ($body -match '(?m)data[:]\s*\[DONE\]') "正文末尾未找到 [DONE]"

# --- 6. 缓存命中证据 ---
Write-Host "`n[6] 缓存命中（L1/L2 精确缓存，非语义缓存）" -ForegroundColor Yellow
# 用带随机后缀的提示词，保证本轮第一次一定是 MISS，
# 第二次（请求体逐字相同）应当命中。
$cacheBody = @{
    model = $Model
    messages = @(@{ role = 'user'; content = "评审缓存演示 #$nonce" })
    temperature = 0
    max_tokens = 16
}
$r1 = Invoke-Raw 'POST' '/v1/chat/completions' $cacheBody $auth
$status1 = Get-HeaderValue $r1.headers 'X-Cache-Status'
$r2 = Invoke-Raw 'POST' '/v1/chat/completions' $cacheBody $auth
$status2 = Get-HeaderValue $r2.headers 'X-Cache-Status'
$layer2 = Get-HeaderValue $r2.headers 'X-Cache-Layer'
Check '重复请求第一次为 MISS' ($status1 -eq 'MISS') "实际 X-Cache-Status=$status1"
Check '重复请求第二次命中' ($status2 -eq 'HIT' -or $status2 -eq 'MERGED') "实际 X-Cache-Status=$status2"
Check '命中响应带 X-Cache-Layer' (-not [string]::IsNullOrWhiteSpace([string]$layer2)) "实际 X-Cache-Layer=$layer2"

# /debug/cache 的**只读视图**用**业务密钥**：这是当前实现的行为（api.md 的路由表把
# /debug/cache 写成"管理密钥"，与实现不一致，已登记为 D13 偏差，见
# docs/INTERFACES.md「已知契约偏差」）。⚠️ 别把它扩大成"所有 /debug/* 用业务密钥"：
# 写操作（?action=reset）与 /debug/pprof/* 走的是管理密钥。仓库自带的 demo profile
# 也用业务密钥调用只读诊断面，说明该行为是既定的，不是本次配置引入的。
$r = Invoke-Raw 'GET' '/debug/cache' $null $auth
$hits = $null; $lookups = $null; $l1 = $null; $l2 = $null
try {
    $st = $r.body | ConvertFrom-Json
    $hits = $st.hits; $lookups = $st.lookups
    $l1 = $st.layer_hits.L1; $l2 = $st.layer_hits.L2
} catch { }
Check 'GET /debug/cache 返回 200' ($r.status -eq 200) "实际 $($r.status): $($r.body)"
Check '缓存统计中命中数大于 0' ($null -ne $hits -and [int64]$hits -gt 0) "hits=$hits lookups=$lookups"
Write-Host ("    缓存分层命中: L1=$l1 L2=$l2（hits=$hits lookups=$lookups）") -ForegroundColor DarkGray

# --- 汇总 ---
Write-Host ""
Write-Host ("通过 {0} 项，失败 {1} 项。" -f $pass, $fail) -ForegroundColor $(if ($fail -eq 0) { 'Green' } else { 'Red' })
if ($fail -eq 0) {
    Write-Host "注意：以上只证明**功能**可用。后端是 Mock 仿真输出，响应耗时不是真实模型性能；默认入口 L3 关闭，未验证语义缓存命中。" -ForegroundColor Yellow
    exit 0
}
exit 1
