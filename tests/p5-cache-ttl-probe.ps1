# 缓存有效期实测探针：直接量出 L1 条目的**有效** TTL
#
# 为什么需要单独量：
#
#	严格复测中出现了无法用配置解释的现象——`config.real.yaml` 配的是
#	`l1.ttl_seconds: 300`（启动日志也打印 `l1_ttl: 5m0s`），但一轮 3.5 分钟的
#	压测里网关自报 `l1.Expired = 131`、`l2.Hits = 0`。这两项放在一起意味着：
#	L1 条目在配置的 5 分钟之前就失效了，而 L2（Redis）又没有兜住，
#	于是每一个"L1 过期"都直接变成一次后端未命中。
#	实测表现就是：重复请求在压测中途成片地未命中（第 1 轮 11 次），
#	命中率被无声地拉低 6%。
#
#	这类"配置说 5 分钟、实际活了几十秒"的偏差，靠读日志是看不出来的
#	（日志只打印配置值），必须直接测量。
#
# 方法（不依赖任何内部状态，只看对外行为）：
#   1. 清空缓存
#   2. 发一条可缓存的请求（记为 t0，此时应当 MISS 并写入）
#   3. 每隔几秒用**完全相同**的请求再打一次，记录 HIT/MISS
#   4. 第一次出现 MISS 的时刻 − t0 = 实测有效期（下界）
#
# 同时读 /debug/cache 的 l1/l2 计数，把"过期"与"回源"对应起来。
#
# 用法：
#   pwsh -File tests/p5-cache-ttl-probe.ps1                    # 默认最长探测 8 分钟
#   pwsh -File tests/p5-cache-ttl-probe.ps1 -MaxMinutes 3

[CmdletBinding()]
param(
    [string]$GatewayURL = 'http://127.0.0.1:8080',
    [string]$Key = 'sk-dev-local-only',
    [string]$Model = 'qwen2.5-1.5b-instruct',
    [int]$IntervalSec = 10,
    [int]$MaxMinutes = 8,
    [string]$Dir = ''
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

New-Item -ItemType Directory -Force -Path $Dir | Out-Null
$H = @{ Authorization = "Bearer $Key" }

# 提示词固定，保证键完全一致；System Prompt 也固定。
$body = @{
    model       = $Model
    messages    = @(
        @{ role = 'system'; content = '你是缓存有效期探针，请只回答一个字。' }
        @{ role = 'user'; content = '缓存有效期探针固定问题：请回答"好"。' }
    )
    temperature = 0
    max_tokens  = 4
    stream      = $true
} | ConvertTo-Json -Depth 6 -Compress

function Invoke-Probe {
    # 用流式请求，读取 X-Cache-Status 头判断命中与否
    $req = [System.Net.HttpWebRequest]::Create("$GatewayURL/v1/chat/completions")
    $req.Method = 'POST'
    $req.ContentType = 'application/json'
    $req.Headers.Add('Authorization', "Bearer $Key")
    $req.Headers.Add('X-Tenant-Id', 'ttl-probe')
    $bytes = [System.Text.Encoding]::UTF8.GetBytes($body)
    $req.ContentLength = $bytes.Length
    $s = $req.GetRequestStream(); $s.Write($bytes, 0, $bytes.Length); $s.Close()
    try {
        $resp = $req.GetResponse()
        $status = $resp.Headers['X-Cache-Status']
        $layer = $resp.Headers['X-Cache-Layer']
        $sr = New-Object System.IO.StreamReader($resp.GetResponseStream())
        $null = $sr.ReadToEnd(); $sr.Close(); $resp.Close()
        return @{ status = $status; layer = $layer }
    } catch {
        return @{ status = "ERR:$($_.Exception.Message)"; layer = '' }
    }
}

function Get-CacheStats {
    try { return Invoke-RestMethod -Uri "$GatewayURL/debug/cache" -Headers $H -TimeoutSec 20 } catch { return $null }
}

Write-Host "`n########## 缓存有效期实测 ##########" -ForegroundColor Cyan
Write-Host "目标: $GatewayURL   探测间隔: ${IntervalSec}s   上限: ${MaxMinutes} 分钟`n"

$before = Get-CacheStats
if ($null -eq $before) { throw "无法读取 /debug/cache，请确认网关在运行且 Key 正确" }
Write-Host ("清空前: l1.Entries={0} l1.Expired={1} l2.Entries={2} l2.Hits={3}" -f `
        $before.l1.Entries, $before.l1.Expired, $before.l2.Entries, $before.l2.Hits) -ForegroundColor DarkGray

try {
    Invoke-RestMethod -Uri "$GatewayURL/debug/cache?action=reset" -Method POST -Headers $H -TimeoutSec 60 | Out-Null
} catch { throw "清空缓存失败: $($_.Exception.Message)" }

$first = Invoke-Probe
$t0 = Get-Date
Write-Host ("t=0s      首次请求: cache_status={0}  （期望 MISS，表示已写入）" -f $first.status) `
    -ForegroundColor $(if ($first.status -eq 'MISS') { 'Green' } else { 'Yellow' })

$ttl = $null
$deadline = $t0.AddMinutes($MaxMinutes)
while ((Get-Date) -lt $deadline) {
    Start-Sleep -Seconds $IntervalSec
    $elapsed = [math]::Round(((Get-Date) - $t0).TotalSeconds, 0)
    $r = Invoke-Probe
    $st = Get-CacheStats
    $exp = if ($st) { $st.l1.Expired } else { '?' }
    $l2h = if ($st) { $st.l2.Hits } else { '?' }
    Write-Host ("t={0,-5}s  cache_status={1,-8} layer={2,-6} l1.Expired={3,-5} l2.Hits={4}" -f `
            $elapsed, $r.status, $r.layer, $exp, $l2h) `
        -ForegroundColor $(if ($r.status -eq 'HIT') { 'Green' } else { 'Red' })
    if ($r.status -ne 'HIT') {
        $ttl = $elapsed
        break
    }
}

Write-Host ""
if ($null -ne $ttl) {
    Write-Host "实测有效期（下界）≈ ${ttl}s   —— 即条目在 ${ttl}s 内已失效" -ForegroundColor Yellow
    Write-Host "对照: config.real.yaml 配的是 l1.ttl_seconds=300（5 分钟）" -ForegroundColor DarkGray
} else {
    Write-Host "在 ${MaxMinutes} 分钟内始终命中：有效期 >= $($MaxMinutes*60)s" -ForegroundColor Green
}

$after = Get-CacheStats
if ($after) {
    Write-Host ("`n结束统计: l1.Entries={0} l1.Hits={1} l1.Misses={2} l1.Expired={3} l1.Evictions={4}" -f `
            $after.l1.Entries, $after.l1.Hits, $after.l1.Misses, $after.l1.Expired, $after.l1.Evictions)
    Write-Host ("          l2.Entries={0} l2.Hits={1} l2.Misses={2}" -f `
            $after.l2.Entries, $after.l2.Hits, $after.l2.Misses)
}

@{ measured_ttl_seconds = $ttl; interval_sec = $IntervalSec; max_minutes = $MaxMinutes; at = (Get-Date).ToString('o') } |
    ConvertTo-Json | Set-Content (Join-Path $Dir 'cache_ttl_probe.json') -Encoding UTF8
Write-Host "`n结果已写入: $(Join-Path $Dir 'cache_ttl_probe.json')`n" -ForegroundColor Cyan
