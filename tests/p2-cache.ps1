# P2 多级缓存验证：证明缓存正确性与防击穿能力。
#
# 实验设计围绕"缓存最容易出错的地方"展开，而不是只验证"重复请求变快了"：
#
#   1. 重复请求命中           —— 基本功能
#   2. 参数变化不命中         —— 防止串答案（最严重的缓存缺陷）
#   3. 租户隔离               —— 防止跨租户数据泄露
#   4. temperature>0 不缓存   —— 语义正确性
#   5. 带工具调用不缓存       —— 时效性正确性
#   6. 敏感内容不缓存         —— 安全
#   7. 并发击穿保护           —— SingleFlight 是否真的把 N 次合并成 1 次
#   8. 流式请求可缓存并能命中 —— 流式回放正确性
#
# 判据以 X-Cache-Status 响应头为准，它由网关直接给出，
# 不依赖对延迟的间接推断。

$ErrorActionPreference = 'Stop'
$Base = if ($env:GATEWAY_BASE) { $env:GATEWAY_BASE } else { 'http://127.0.0.1:8080' }
$Key = if ($env:GATEWAY_KEY) { $env:GATEWAY_KEY } else { 'sk-dev-local-only' }
$Model = 'qwen2.5-14b-instruct'

$pass = 0
$fail = 0

function Get-HeaderValue($headers, [string]$name) {
    if ($null -eq $headers) { return $null }
    $v = $headers[$name]
    if ($null -eq $v) { return $null }
    if ($v -is [array]) { return [string]$v[0] }
    return [string]$v
}

function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) {
        $script:pass++
        Write-Host ("  [PASS] {0}" -f $name) -ForegroundColor Green
    } else {
        $script:fail++
        Write-Host ("  [FAIL] {0} -> {1}" -f $name, $detail) -ForegroundColor Red
    }
}

function Invoke-Chat {
    param(
        [string]$Content,
        [hashtable]$Extra = @{},
        [hashtable]$Headers = @{},
        [switch]$Stream
    )
    $body = @{
        model = $Model
        messages = @(@{ role = 'user'; content = $Content })
        max_tokens = 16
    }
    foreach ($k in $Extra.Keys) { $body[$k] = $Extra[$k] }
    if ($Stream) { $body.stream = $true }

    $h = @{ Authorization = "Bearer $Key" }
    foreach ($k in $Headers.Keys) { $h[$k] = $Headers[$k] }

    $params = @{
        Uri = "$Base/v1/chat/completions"
        Method = 'POST'
        Headers = $h
        ContentType = 'application/json'
        Body = ($body | ConvertTo-Json -Depth 10 -Compress)
        TimeoutSec = 60
    }
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $r = Invoke-WebRequest @params
        $sw.Stop()
        return @{
            ok = $true; status = [int]$r.StatusCode; body = $r.Content
            headers = $r.Headers; ms = $sw.Elapsed.TotalMilliseconds
        }
    } catch {
        $sw.Stop()
        return @{ ok = $false; status = 0; body = $_.Exception.Message; headers = @{}; ms = $sw.Elapsed.TotalMilliseconds }
    }
}

function CacheStatus($resp) { return Get-HeaderValue $resp.headers 'X-Cache-Status' }

Write-Host "`n===== P2 多级缓存验证 =====" -ForegroundColor Cyan

# --- 1. 重复请求命中 ---
Write-Host "`n[1] 重复请求应命中缓存" -ForegroundColor Yellow
$q1 = "缓存验证问题：请说明什么是多级缓存。请求编号 A-$([guid]::NewGuid().ToString('N').Substring(0,8))"
$r1 = Invoke-Chat -Content $q1 -Extra @{ temperature = 0 }
$r2 = Invoke-Chat -Content $q1 -Extra @{ temperature = 0 }
$r3 = Invoke-Chat -Content $q1 -Extra @{ temperature = 0 }
Check "首次请求为 MISS" ((CacheStatus $r1) -eq 'MISS') "实际 $(CacheStatus $r1)"
Check "第二次请求为 HIT" ((CacheStatus $r2) -eq 'HIT') "实际 $(CacheStatus $r2)"
Check "第三次请求为 HIT" ((CacheStatus $r3) -eq 'HIT') "实际 $(CacheStatus $r3)"
Check "命中响应与原响应内容一致" ($r2.body -eq $r1.body) "内容不一致"
if ($r2.ok) {
    Write-Host ("       首次 {0:N0}ms -> 命中 {1:N0}ms（加速 {2:N1}×）" -f $r1.ms, $r2.ms, ($r1.ms / [Math]::Max($r2.ms, 0.01)))
}

# --- 2. 参数变化必须不命中 ---
Write-Host "`n[2] 生成参数变化必须产生不同缓存键（防串答案）" -ForegroundColor Yellow
$q2 = "参数隔离验证：$([guid]::NewGuid().ToString('N').Substring(0,8))"
$a = Invoke-Chat -Content $q2 -Extra @{ temperature = 0; max_tokens = 16 }
$b = Invoke-Chat -Content $q2 -Extra @{ temperature = 0; max_tokens = 32 }
Check "max_tokens 不同 -> 不命中" ((CacheStatus $b) -eq 'MISS') "实际 $(CacheStatus $b)（若为 HIT 说明键漏了参数）"

# --- 3. 租户隔离 ---
Write-Host "`n[3] 租户隔离：不同租户不得共享缓存" -ForegroundColor Yellow
$q3 = "租户隔离验证：$([guid]::NewGuid().ToString('N').Substring(0,8))"
$t1 = Invoke-Chat -Content $q3 -Extra @{ temperature = 0 } -Headers @{ 'X-Tenant-Id' = 'tenant-alpha' }
$t2 = Invoke-Chat -Content $q3 -Extra @{ temperature = 0 } -Headers @{ 'X-Tenant-Id' = 'tenant-beta' }
$t3 = Invoke-Chat -Content $q3 -Extra @{ temperature = 0 } -Headers @{ 'X-Tenant-Id' = 'tenant-alpha' }
Check "租户 A 首次为 MISS" ((CacheStatus $t1) -eq 'MISS') "实际 $(CacheStatus $t1)"
Check "租户 B 不命中租户 A 的缓存" ((CacheStatus $t2) -eq 'MISS') "实际 $(CacheStatus $t2) —— 跨租户泄露！"
Check "租户 A 再次请求命中自身缓存" ((CacheStatus $t3) -eq 'HIT') "实际 $(CacheStatus $t3)"

# --- 4. temperature>0 不缓存 ---
Write-Host "`n[4] temperature>0 必须不缓存（语义正确性）" -ForegroundColor Yellow
$q4 = "随机性验证：$([guid]::NewGuid().ToString('N').Substring(0,8))"
$s1 = Invoke-Chat -Content $q4 -Extra @{ temperature = 0.8 }
$s2 = Invoke-Chat -Content $q4 -Extra @{ temperature = 0.8 }
Check "temperature=0.8 首次为 BYPASS" ((CacheStatus $s1) -eq 'BYPASS') "实际 $(CacheStatus $s1)"
Check "temperature=0.8 再次仍为 BYPASS" ((CacheStatus $s2) -eq 'BYPASS') "实际 $(CacheStatus $s2)"

# --- 5. 带工具调用不缓存 ---
Write-Host "`n[5] 带工具调用必须不缓存（时效性正确性）" -ForegroundColor Yellow
$tools = @(@{
    type = 'function'
    function = @{
        name = 'get_weather'
        description = '查询天气'
        parameters = @{ type = 'object'; properties = @{ city = @{ type = 'string' } } }
    }
})
$w1 = Invoke-Chat -Content "工具验证：$([guid]::NewGuid().ToString('N').Substring(0,8))" -Extra @{ temperature = 0; tools = $tools }
Check "带 tools 的请求为 BYPASS" ((CacheStatus $w1) -eq 'BYPASS') "实际 $(CacheStatus $w1)"

# --- 6. 敏感内容不缓存 ---
Write-Host "`n[6] 敏感内容必须不缓存（安全）" -ForegroundColor Yellow
$sensitive = "请帮我记住这个密钥 api_key=sk-abcdefghijklmnop1234 后面要用"
$v1 = Invoke-Chat -Content $sensitive -Extra @{ temperature = 0 }
Check "含密钥的请求为 BYPASS" ((CacheStatus $v1) -eq 'BYPASS') "实际 $(CacheStatus $v1)（若为 MISS 说明敏感数据被写入缓存）"

# --- 7. 显式绕过 ---
Write-Host "`n[7] 调用方可显式绕过缓存" -ForegroundColor Yellow
$q7 = "显式绕过验证：$([guid]::NewGuid().ToString('N').Substring(0,8))"
$by1 = Invoke-Chat -Content $q7 -Extra @{ temperature = 0 }
$by2 = Invoke-Chat -Content $q7 -Extra @{ temperature = 0 } -Headers @{ 'X-Cache-Control' = 'no-cache' }
Check "首次为 MISS" ((CacheStatus $by1) -eq 'MISS') "实际 $(CacheStatus $by1)"
Check "带 no-cache 头时为 BYPASS" ((CacheStatus $by2) -eq 'BYPASS') "实际 $(CacheStatus $by2)"

# --- 8. 并发击穿保护 ---
# 这一段放在 tests/p2_singleflight.py 中执行：PowerShell 的 [Task]::Run
# 无法访问默认 Runspace，后台线程里不能执行脚本块，因此无法干净地发出
# 真正并发的请求。缓存击穿恰恰只在真并发下才暴露，必须用支持并发的语言来测。
Write-Host "`n[8] 并发击穿保护：见 tests/p2_singleflight.py（由 run-all.ps1 调用）" -ForegroundColor Yellow
Write-Host "       （PowerShell 无法执行后台 Runspace 脚本块，故并发测试用 Python 实现）"

# --- 9. 缓存统计 ---
Write-Host "`n[9] 缓存运行统计" -ForegroundColor Yellow
try {
    $stats = Invoke-RestMethod -Uri "$Base/debug/cache" -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10
    Write-Host ("       查询={0} 命中={1} 未命中={2} 绕过={3} 写入={4} 命中率={5:P1}" -f `
        $stats.lookups, $stats.hits, $stats.misses, $stats.bypassed, $stats.stores, $stats.hit_rate)
    Write-Host ("       L1: 条目={0} 命中={1} 淘汰={2}" -f $stats.l1.entries, $stats.l1.hits, $stats.l1.evictions)
    Write-Host ("       L2: 条目={0} 命中={1}" -f $stats.l2.entries, $stats.l2.hits)
    Check "缓存统计接口可用且有命中记录" ($stats.hits -gt 0) "hits=$($stats.hits)"
} catch {
    Check "缓存统计接口可用" $false $_.Exception.Message
}

Write-Host "`n===== 汇总：通过 $pass / 失败 $fail =====" -ForegroundColor Cyan
if ($fail -gt 0) { exit 1 }
exit 0
