# P4 可观测与可靠性验证。
#
# 验证内容：
#   1. /metrics 端点可用且输出标准 Prometheus 文本格式
#   2. 关键指标齐全（对应 KPI-05 的可观测覆盖要求）
#   3. 请求、缓存、路由、实例四类指标都随流量变化
#   4. 限流生效且返回 429 + Retry-After
#   5. 租户隔离：一个租户超限不影响另一个
#   6. 限流维度可区分（QPS vs 并发）
#   7. 指标标签基数受控（不会被打爆）
#   8. 首 Token 延迟与耗时直方图可用于计算 P99

$ErrorActionPreference = 'Stop'
$Base = if ($env:GATEWAY_BASE) { $env:GATEWAY_BASE } else { 'http://127.0.0.1:8080' }
$Key = if ($env:GATEWAY_KEY) { $env:GATEWAY_KEY } else { 'sk-dev-local-only' }
$AdminKey = $env:GATEWAY_ADMIN_KEY
if ([string]::IsNullOrWhiteSpace($AdminKey) -or $AdminKey -eq $Key) {
    throw 'GATEWAY_ADMIN_KEY must be set to a separate management key.'
}
$Model = 'qwen2.5-14b-instruct'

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

function Get-Metrics {
    return (Invoke-WebRequest -Uri "$Base/metrics" -TimeoutSec 15).Content
}

function MetricValue([string]$text, [string]$pattern) {
    # 必须先排除注释行：Prometheus 文本格式里 # HELP 行也包含指标名，
    # 若不过滤，正则会先匹配到 HELP 行的中文说明，取最后一个空格分段
    # 得到一句中文，再转 double 就抛错。
    $line = ($text -split "`n" |
        Where-Object { $_ -notmatch '^\s*#' -and $_ -match $pattern } |
        Select-Object -First 1)
    if (-not $line) { return $null }
    $parts = ($line.Trim() -split '\s+')
    return [double]$parts[-1]
}

function Invoke-Chat {
    param([string]$Content, [string]$Tenant = '', [hashtable]$Extra = @{})
    $body = @{ model = $Model; messages = @(@{ role = 'user'; content = $Content }); max_tokens = 8 }
    foreach ($k in $Extra.Keys) { $body[$k] = $Extra[$k] }
    $h = @{ Authorization = "Bearer $Key" }
    if ($Tenant) { $h['X-Tenant-Id'] = $Tenant }
    try {
        $r = Invoke-WebRequest -Uri "$Base/v1/chat/completions" -Method POST -Headers $h `
            -ContentType 'application/json' -Body ($body | ConvertTo-Json -Depth 8 -Compress) -TimeoutSec 60
        return @{ status = [int]$r.StatusCode; headers = $r.Headers; ok = $true }
    } catch {
        $resp = $_.Exception.Response
        return @{
            status = if ($resp) { [int]$resp.StatusCode } else { 0 }
            headers = if ($resp) { $resp.Headers } else { @{} }
            ok = $false
        }
    }
}

Write-Host "`n===== P4 可观测与可靠性验证 =====" -ForegroundColor Cyan

# --- 1. /metrics 可用性与格式 ---
Write-Host "`n[1] /metrics 端点与格式" -ForegroundColor Yellow
try {
    $m = Get-Metrics
    Check "/metrics 返回 200" ($m.Length -gt 0) "内容为空"
    Check "输出为标准 Prometheus 文本格式（含 HELP/TYPE）" `
        (($m -match '# HELP') -and ($m -match '# TYPE')) "缺少 HELP/TYPE 注释行"
} catch {
    Check "/metrics 可访问" $false $_.Exception.Message
    Write-Host "`n无法读取指标，终止。" -ForegroundColor Red
    exit 1
}

# --- 2. 关键指标齐全（KPI-05 覆盖项）---
#
# 注意：Prometheus 的 CounterVec/HistogramVec 是**惰性**的——某个标签组合
# 从未被赋值时，该时间序列不会出现在输出里。因此检查"指标是否齐全"之前，
# 必须先产生覆盖各类路径的流量，否则会把"还没触发"误判成"没有实现"。
Write-Host "`n[2] 关键指标齐全（KPI-05 可观测覆盖）" -ForegroundColor Yellow
Write-Host "       先产生覆盖各路径的流量（非流式/流式/命中/绕过/亲和）..."

$warmupSys = "可观测性预热用的系统提示词。" + ("填充内容以构成可共享前缀。" * 12)

# 非流式：写入缓存
$warmupQ = "预热请求 $([guid]::NewGuid().ToString('N').Substring(0,8))"
Invoke-Chat -Content $warmupQ -Extra @{ temperature = 0 } | Out-Null
# 非流式：命中缓存 -> 产生 cache_layer_hits
Invoke-Chat -Content $warmupQ -Extra @{ temperature = 0 } | Out-Null
# 绕过缓存（temperature>0）
Invoke-Chat -Content $warmupQ -Extra @{ temperature = 0.9 } | Out-Null
# 带长 System Prompt 的请求 -> 产生亲和度与门控指标
for ($i = 0; $i -lt 3; $i++) {
    $body = @{
        model = $Model
        messages = @(
            @{ role = 'system'; content = $warmupSys },
            @{ role = 'user'; content = "亲和预热 $i" }
        )
        temperature = 0
        max_tokens = 8
    } | ConvertTo-Json -Depth 8 -Compress
    try {
        Invoke-WebRequest -Uri "$Base/v1/chat/completions" -Method POST `
            -Headers @{ Authorization = "Bearer $Key"; 'X-Cache-Control' = 'no-cache' } `
            -ContentType 'application/json' -Body $body -TimeoutSec 60 | Out-Null
    } catch { }
}

# 流式：产生 TPOT 与 Token 指标（usage 只在流末尾出现）
$streamBody = @{
    model = $Model
    messages = @(@{ role = 'user'; content = "流式预热 $([guid]::NewGuid().ToString('N').Substring(0,8))" })
    temperature = 0.9
    max_tokens = 16
    stream = $true
} | ConvertTo-Json -Depth 8 -Compress
$sf = Join-Path $env:TEMP 'p4_stream_body.json'
$so = Join-Path $env:TEMP 'p4_stream_out.txt'
Set-Content -Path $sf -Value $streamBody -NoNewline -Encoding UTF8
& curl.exe -s -N -o $so -X POST "$Base/v1/chat/completions" `
    -H "Authorization: Bearer $Key" -H "Content-Type: application/json" `
    --data-binary "@$sf" 2>$null | Out-Null

# 摘除一个实例再发请求 -> 产生 backend_rejected（硬过滤剔除）
try {
    Invoke-RestMethod -Uri "http://127.0.0.1:9001/admin/down" -Method POST -TimeoutSec 10 | Out-Null
    Start-Sleep -Seconds 9   # 等健康探测连续失败触发熔断
    Invoke-Chat -Content "剔除指标预热 $([guid]::NewGuid().ToString('N').Substring(0,8))" -Extra @{ temperature = 0.9 } | Out-Null
} catch { }
finally {
    try { Invoke-RestMethod -Uri "http://127.0.0.1:9001/admin/up" -Method POST -TimeoutSec 10 | Out-Null } catch { }
}
Start-Sleep -Seconds 12  # 等实例恢复

$m = Get-Metrics
$required = @{
    'QPS'          = 'routecache_requests_total'
    '请求耗时'      = 'routecache_request_duration_seconds'
    '首 Token 延迟' = 'routecache_ttft_seconds'
    '每 Token 耗时' = 'routecache_tpot_seconds'
    'Token 用量'    = 'routecache_tokens_total'
    '在途请求'      = 'routecache_inflight_requests'
    '缓存查询'      = 'routecache_cache_lookups_total'
    '缓存分层命中'  = 'routecache_cache_layer_hits_total'
    '缓存击穿合并'  = 'routecache_cache_singleflight_merged_total'
    '路由决策'      = 'routecache_route_decisions_total'
    '成本函数打分'  = 'routecache_route_cost'
    '亲和度'        = 'routecache_affinity_raw'
    '亲和门控'      = 'routecache_affinity_gate'
    '硬过滤剔除'    = 'routecache_backend_rejected_total'
    '实例健康'      = 'routecache_instance_healthy'
    '熔断状态'      = 'routecache_breaker_state'
    '实例 TTFT'     = 'routecache_instance_ewma_ttft_seconds'
    '实例显存'      = 'routecache_instance_gpu_usage_ratio'
    'Go 运行时'     = 'go_goroutines'
}
$missing = @()
foreach ($k in $required.Keys) {
    # 只匹配有值的样本行（排除注释行），才能真实反映"该指标是否被赋值过"。
    $hasSample = (($m -split "`n") |
        Where-Object { $_ -notmatch '^\s*#' -and $_ -match [regex]::Escape($required[$k]) }).Count -gt 0
    if (-not $hasSample) { $missing += $k }
}
Check ("关键指标齐全且有数据（{0} 项）" -f $required.Count) ($missing.Count -eq 0) ("缺少: " + ($missing -join ', '))

# 限流指标单独在第 6 步校验：只有在真正触发过限流之后，
# routecache_rate_limited_total 才会存在（Prometheus 的 CounterVec 是惰性的）。
# 把它放进上面的清单会让校验结果依赖步骤顺序，属于测试自身的脆弱性。

# --- 3. 流量驱动指标变化 ---
Write-Host "`n[3] 流量驱动指标变化" -ForegroundColor Yellow
$before = MetricValue (Get-Metrics) 'routecache_requests_total\{.*status="200".*\}'
if ($null -eq $before) { $before = 0 }

$q = "P4 指标验证 $([guid]::NewGuid().ToString('N').Substring(0,8))"
Invoke-Chat -Content $q -Extra @{ temperature = 0 } | Out-Null   # MISS
Invoke-Chat -Content $q -Extra @{ temperature = 0 } | Out-Null   # HIT
Invoke-Chat -Content $q -Extra @{ temperature = 0.9 } | Out-Null # BYPASS
Start-Sleep -Seconds 2

$m2 = Get-Metrics
$hitVal = MetricValue $m2 'routecache_cache_lookups_total\{result="hit"\}'
$missVal = MetricValue $m2 'routecache_cache_lookups_total\{result="miss"\}'
$bypassVal = MetricValue $m2 'routecache_cache_lookups_total\{result="bypass"\}'

Check "缓存命中被记录" ($null -ne $hitVal -and $hitVal -gt 0) "hit=$hitVal"
Check "缓存未命中被记录" ($null -ne $missVal -and $missVal -gt 0) "miss=$missVal"
Check "缓存绕过被记录（temperature>0）" ($null -ne $bypassVal -and $bypassVal -gt 0) "bypass=$bypassVal"

$ttftCount = MetricValue $m2 'routecache_ttft_seconds_count'
Check "TTFT 直方图有样本（可用于算 P99）" ($null -ne $ttftCount -and $ttftCount -gt 0) "count=$ttftCount"

$routeVal = MetricValue $m2 'routecache_route_decisions_total'
Check "路由决策被记录" ($null -ne $routeVal -and $routeVal -gt 0) "decisions=$routeVal"

$healthVal = MetricValue $m2 'routecache_instance_healthy\{instance="mock-a"'
Check "实例健康状态被上报" ($healthVal -eq 1) "healthy=$healthVal"

# --- 4. 限流生效 ---
Write-Host "`n[4] 限流生效（租户 limit-demo: QPS=3）" -ForegroundColor Yellow
$rlBefore = MetricValue (Get-Metrics) 'routecache_rate_limited_total'
if ($null -eq $rlBefore) { $rlBefore = 0 }

# 用 curl.exe 发请求而不是 Invoke-WebRequest。
#
# 原因：PowerShell 7 把非 2xx 响应包装成异常，而异常的 Response 对象
# 在跨平台管道里经常取不到自定义响应头（Retry-After 就属于这种）。
# 用 curl 能可靠地拿到状态码与全部响应头，避免把"测试读不到头"
# 误判成"网关没设头"。
$bodyFile = Join-Path $env:TEMP 'p4_rl_body.json'
$hdrFile = Join-Path $env:TEMP 'p4_rl_hdr.txt'
$outFile = Join-Path $env:TEMP 'p4_rl_out.txt'
@{ model = $Model; messages = @(@{ role = 'user'; content = '限流验证' }); temperature = 0.5; max_tokens = 4 } |
    ConvertTo-Json -Depth 8 -Compress | Set-Content -Path $bodyFile -NoNewline -Encoding UTF8

$allowed = 0
$denied = 0
$sawRetryAfter = $false
$retryAfterValue = ''
for ($i = 0; $i -lt 8; $i++) {
    $code = & curl.exe -s -o $outFile -D $hdrFile -w "%{http_code}" `
        -X POST "$Base/v1/chat/completions" `
        -H "Authorization: Bearer $Key" `
        -H "X-Tenant-Id: limit-demo" `
        -H "Content-Type: application/json" `
        --data-binary "@$bodyFile" 2>$null

    if ($code -eq '429') {
        $denied++
        $hdr = Get-Content $hdrFile -Raw
        $ra = ($hdr -split "`r?`n" | Where-Object { $_ -match '^Retry-After:' } | Select-Object -First 1)
        if ($ra) {
            $sawRetryAfter = $true
            $retryAfterValue = $ra.Trim()
        }
    } elseif ($code -eq '200') {
        $allowed++
    }
}
Write-Host ("       放行={0}  被拒(429)={1}" -f $allowed, $denied)
Check "超出配额时返回 429" ($denied -gt 0) "8 次请求无一次被拒"
Check "429 响应带 Retry-After 头（$retryAfterValue）" $sawRetryAfter "缺少 Retry-After"

# --- 5. 租户隔离 ---
Write-Host "`n[5] 限流租户隔离" -ForegroundColor Yellow
$r = Invoke-Chat -Content "隔离验证 $([guid]::NewGuid().ToString('N').Substring(0,8))" -Tenant 'other-tenant' -Extra @{ temperature = 0.5 }
Check "其他租户不受 limit-demo 超限影响" ($r.status -eq 200) "其他租户被拒: status=$($r.status)"

# --- 6. 限流指标 ---
Write-Host "`n[6] 限流指标" -ForegroundColor Yellow
Start-Sleep -Seconds 1
$m3 = Get-Metrics
$rlVal = MetricValue $m3 'routecache_rate_limited_total\{.*tenant="limit-demo"'
Check "限流计数被记录且带租户标签" ($null -ne $rlVal -and $rlVal -gt $rlBefore) "before=$rlBefore after=$rlVal"
Check "限流维度标签存在（qps/concurrency）" ($m3 -match 'routecache_rate_limited_total\{dimension="[a-z_]+",tenant=') "未找到维度标签"

# --- 7. 标签基数受控 ---
Write-Host "`n[7] 指标标签基数受控" -ForegroundColor Yellow
$totalSeries = ($m3 -split "`n" | Where-Object { $_ -match '^routecache_' -and $_ -notmatch '^#' }).Count
Write-Host ("       routecache_ 指标行总数 = {0}" -f $totalSeries)
# 上界按"标签组合数的合理规模"估算；若把 request_id 之类的高基数维度
# 放进标签，这个数字会随请求数线性增长。
Check "指标行数在合理上界内（< 3000）" ($totalSeries -lt 3000) "行数 $totalSeries，标签基数可能失控"

# --- 8. 限流统计接口 ---
Write-Host "`n[8] /debug/ratelimit 接口" -ForegroundColor Yellow
try {
    $rl = Invoke-RestMethod -Uri "$Base/debug/ratelimit" -Headers @{ Authorization = "Bearer $AdminKey" } -TimeoutSec 10
    Write-Host ("       启用={0} 放行={1} 拒绝={2} 活跃租户={3} 全局在途={4}" -f `
        $rl.enabled, $rl.allowed, $rl.rejected, $rl.active_tenants, $rl.global_inflight)
    Check "限流已启用" ($rl.enabled -eq $true) "enabled=$($rl.enabled)"
    Check "拒绝计数大于 0" ($rl.rejected -gt 0) "rejected=$($rl.rejected)"
    Check "无遗留全局在途请求（Release 未泄漏）" ($rl.global_inflight -eq 0) "global_inflight=$($rl.global_inflight)"
} catch {
    Check "/debug/ratelimit 可访问" $false $_.Exception.Message
}

Write-Host "`n===== 汇总：通过 $pass / 失败 $fail =====" -ForegroundColor Cyan
if ($fail -gt 0) { exit 1 }
exit 0
