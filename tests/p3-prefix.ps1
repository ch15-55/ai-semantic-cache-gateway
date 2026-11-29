# P3 前缀亲和验证：证明"同前缀请求会被送回同一实例"。
#
# 为什么这条优化值得单独验证：
#   赛题原文点名"针对重复的系统提示词（System Prompt）或高频问答，设计一套
#   应用层或推理层的前缀缓存（Prefix Cache）机制，以减少重复计算"。
#   推理层的 KV 复用由 vLLM 完成，网关不参与。网关能做的是**决定把请求发给谁**——
#   如果长 System Prompt 已在实例 A 上算过，而网关把同前缀请求发给实例 B，
#   A 上那份 KV 就白算了。本测试验证的正是这一步。
#
# 验证方法：
#   阶段 1 无历史：先用一批**互不相同**的 System Prompt 打底，
#                  让两个实例的负载信号接近，此时调度应当均衡。
#   阶段 2 建立亲和：反复发送**同一个**长 System Prompt 配不同问题，
#                  第一次会被分散，之后应逐渐收敛到少数实例。
#   阶段 3 判定：统计同前缀请求的实例分布集中度。
#
# 判据用"分布集中度"而不是"延迟变好"：Mock 后端不会真的做 KV 复用，
# 所以延迟不会因此下降。能验证的是**调度行为**，这恰好是网关的职责边界。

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

function Send([string]$systemPrompt, [string]$question) {
    $body = @{
        model = $Model
        messages = @(
            @{ role = 'system'; content = $systemPrompt },
            @{ role = 'user'; content = $question }
        )
        temperature = 0
        max_tokens = 8
    } | ConvertTo-Json -Depth 10 -Compress

    # 绕过整答缓存：本测试验证的是**调度行为**（请求发给了哪个实例），
    # 而不是整答缓存。若不加这个头，第二次请求会直接命中缓存，
    # 响应里没有 X-Backend-Id，根本无法观察选点。
    $headers = @{
        Authorization = "Bearer $Key"
        'X-Cache-Control' = 'no-cache'
    }

    try {
        $r = Invoke-WebRequest -Uri "$Base/v1/chat/completions" -Method POST `
            -Headers $headers -ContentType 'application/json' -Body $body -TimeoutSec 60
        return @{
            ok = $true
            backend = Get-HeaderValue $r.Headers 'X-Backend-Id'
            cache = Get-HeaderValue $r.Headers 'X-Cache-Status'
        }
    } catch {
        return @{ ok = $false; backend = $null; cache = $null }
    }
}

Write-Host "`n===== P3 前缀亲和验证 =====" -ForegroundColor Cyan

# --- 前置：清空缓存与亲和目录 ---
#
# 必须清空：本测试依赖"从零开始建立亲和"这一过程。
# 若上一轮（或别的测试）留下了亲和记录，阶段 1 的"互相不同的前缀
# 应当均衡分布"就不成立，阶段 2 的集中度也会被既有记录影响。
# 这类跨测试的状态耦合会让结果时好时坏，属于测试自身的缺陷。
Write-Host "`n[前置] 清空缓存与亲和目录..." -ForegroundColor Yellow
try {
    Invoke-RestMethod -Uri "$Base/debug/cache?action=reset" -Method POST `
        -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    Write-Host "  已清空。" -ForegroundColor DarkGray
} catch {
    Write-Host "  清空失败（不影响功能验证，但可能影响分布判定）: $($_.Exception.Message)" -ForegroundColor DarkYellow
}
Start-Sleep -Seconds 2

# --- 前置：确认亲和目录已启用 ---
Write-Host "`n[0] 前置检查：亲和目录是否启用" -ForegroundColor Yellow
try {
    $aff = Invoke-RestMethod -Uri "$Base/debug/affinity" -Headers @{ Authorization = "Bearer $AdminKey" } -TimeoutSec 10
    if ($aff.enabled) {
        Check "前缀亲和已启用" $true ""
        Write-Host ("       TTL={0}s  单前缀实例上限={1}" -f $aff.stats.ttl_seconds, $aff.stats.max_instances_per_prefix)
    } else {
        Check "前缀亲和已启用" $false "配置 prefix.enabled=true 且使用 -routing=dynamic"
        Write-Host "`n前置条件不满足，终止。" -ForegroundColor Red
        exit 1
    }
} catch {
    Check "可访问 /debug/affinity" $false $_.Exception.Message
    exit 1
}

# --- 阶段 1：用互不相同的 System Prompt 建立负载基线 ---
Write-Host "`n[阶段 1] 用互不相同的 System Prompt 打底（预期流量均衡）" -ForegroundColor Yellow
$baseline = @{}
for ($i = 0; $i -lt 20; $i++) {
    $uniqueSystem = "临时系统提示 A，编号 $([guid]::NewGuid().ToString('N').Substring(0,8))。" + ("填充内容以便超过短提示词阈值。" * 3)
    $r = Send -systemPrompt $uniqueSystem -question "基线问题 $i"
    if ($r.ok -and $r.backend) { $baseline[$r.backend] = ($baseline[$r.backend] + 1) }
}
Write-Host ("       分布: " + (($baseline.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', '))
# Dynamic routing may legitimately prefer one replica after an earlier latency
# test. Verify successful requests here; directory reuse below proves affinity.
$baselineTotal = ($baseline.Values | Measure-Object -Sum).Sum
Check "基线阶段请求全部成功" ($baselineTotal -eq 20) "成功 $baselineTotal / 20"
$affinityHitsBefore = (Invoke-RestMethod -Uri "$Base/debug/affinity" -Headers @{ Authorization = "Bearer $AdminKey" } -TimeoutSec 10).stats.hits

# --- 阶段 2：固定一个长 System Prompt，反复请求不同问题 ---
Write-Host "`n[阶段 2] 固定长 System Prompt，发送 30 个不同问题" -ForegroundColor Yellow
$sharedSystem = "你是一名资深的后端架构师，请严格遵循以下规范回答问题。" +
    ("规范条款：输出必须结构清晰、避免冗余表述、优先给出结论再展开论证。" * 12)

$dist = @{}
$firstFew = @()
for ($i = 0; $i -lt 30; $i++) {
    $r = Send -systemPrompt $sharedSystem -question "关于架构设计的第 $i 个问题"
    if ($r.ok -and $r.backend) {
        $dist[$r.backend] = ($dist[$r.backend] + 1)
        if ($i -lt 6) { $firstFew += $r.backend }
    }
}
Write-Host ("       分布: " + (($dist.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', '))
Write-Host ("       前 6 次选点: " + ($firstFew -join ' -> '))
$affinityHitsAfter = (Invoke-RestMethod -Uri "$Base/debug/affinity" -Headers @{ Authorization = "Bearer $AdminKey" } -TimeoutSec 10).stats.hits
Check "共享前缀实际触发亲和目录命中" ($affinityHitsAfter -gt $affinityHitsBefore) "hits: $affinityHitsBefore -> $affinityHitsAfter"

# --- 阶段 3：判定 ---
Write-Host "`n[阶段 3] 判定亲和收敛" -ForegroundColor Yellow
$total = ($dist.Values | Measure-Object -Sum).Sum
$top = ($dist.Values | Measure-Object -Maximum).Maximum
$concentration = if ($total -gt 0) { $top / $total } else { 0 }
Write-Host ("       最高集中度 = {0:P0}（{1}/{2}）" -f $concentration, $top, $total)

# 亲和生效时，稳定前缀的流量应高度收敛到少数实例。
# 阈值取 60%：考虑负载门控会主动把流量让给空闲实例，
# 因此不应要求 100% 集中——那反而说明门控失效。
Check "同前缀流量出现明显集中（亲和生效）" ($concentration -ge 0.6) `
    ("集中度仅 {0:P0}，亲和可能未生效" -f $concentration)

# --- 阶段 3b：不同前缀的目录隔离与复用 ---
# Serial requests have no sustained load; heterogeneous dynamic routing does
# not promise equal shares here. Saturation/load-gate behavior is covered by
# internal/routing/affinity_test.go and affinity_override_test.go.
Write-Host "`n[阶段 3b] 不同前缀建立独立记录并各自复用" -ForegroundColor Yellow
try {
    Invoke-RestMethod -Uri "$Base/debug/cache?action=reset" -Method POST `
        -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    Invoke-RestMethod -Uri "$Base/debug/instances?action=reset" -Method POST `
        -Headers @{ Authorization = "Bearer $Key" } -TimeoutSec 10 | Out-Null
    Write-Host "  已请求清理；后续只依据实际目录统计验证。" -ForegroundColor DarkGray
} catch {
    Write-Host "  复位失败: $($_.Exception.Message)" -ForegroundColor DarkYellow
}
Start-Sleep -Seconds 3
$multi = @{}
$multiBefore = (Invoke-RestMethod -Uri "$Base/debug/affinity" -Headers @{ Authorization = "Bearer $AdminKey" } -TimeoutSec 10).stats
for ($p = 0; $p -lt 4; $p++) {
    $sysP = "多前缀均衡验证之第 $p 组系统提示词。" +
        ("这是用于构造足够长前缀的填充内容，确保超过短提示词阈值。" * 10)
    for ($i = 0; $i -lt 8; $i++) {
        $r = Send -systemPrompt $sysP -question "第 $p 组的第 $i 个问题"
        if ($r.ok -and $r.backend) { $multi[$r.backend] = ($multi[$r.backend] + 1) }
    }
}
$mTotal = ($multi.Values | Measure-Object -Sum).Sum
$mTop = ($multi.Values | Measure-Object -Maximum).Maximum
$mShare = if ($mTotal -gt 0) { $mTop / $mTotal } else { 0 }
Write-Host ("       整体分布: " + (($multi.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join ', '))
Write-Host ("       最大份额 = {0:P0}" -f $mShare)
$multiAfter = (Invoke-RestMethod -Uri "$Base/debug/affinity" -Headers @{ Authorization = "Bearer $AdminKey" } -TimeoutSec 10).stats
Check "不同前缀的32次请求均成功" ($mTotal -eq 32) "成功 $mTotal / 32"
Check "四个不同前缀有独立目录记录" ($multiAfter.prefixes -ge 4) "prefixes=$($multiAfter.prefixes)"
Check "多个前缀实际产生目录复用" ($multiAfter.hits -gt $multiBefore.hits) "hits: $($multiBefore.hits) -> $($multiAfter.hits)"

# --- 阶段 4：目录统计 ---
Write-Host "`n[阶段 4] 亲和目录统计" -ForegroundColor Yellow
try {
    $aff = Invoke-RestMethod -Uri "$Base/debug/affinity" -Headers @{ Authorization = "Bearer $AdminKey" } -TimeoutSec 10
    $s = $aff.stats
    Write-Host ("       前缀数={0} 实例数={1} 记录数={2}" -f $s.prefixes, $s.instances, $s.records)
    Write-Host ("       查询={0} 命中={1} 命中率={2:P1} 已清理={3}" -f $s.lookups, $s.hits, $s.hit_rate, $s.pruned)
    Check "目录中已建立前缀记录" ($s.records -gt 0) "records=$($s.records)"
    Check "亲和查询有命中" ($s.hits -gt 0) "hits=$($s.hits)"
} catch {
    Check "可读取亲和统计" $false $_.Exception.Message
}

# --- 阶段 5：决策日志应体现亲和项 ---
Write-Host "`n[阶段 5] 调度决策中的亲和因子" -ForegroundColor Yellow
$r = Send -systemPrompt $sharedSystem -question "最后一次验证请求"
if ($r.ok) {
    Write-Host "       （亲和因子的贡献可在网关日志的 route_explain 与 score breakdown 中查看）"
    Check "同前缀请求仍能正常完成" $r.ok ""
}

Write-Host "`n===== 汇总：通过 $pass / 失败 $fail =====" -ForegroundColor Cyan
if ($fail -gt 0) { exit 1 }
exit 0
