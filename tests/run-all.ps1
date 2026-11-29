# 一键跑全部测试。
#
# 前提：deploy/start.ps1 已在另一个终端启动服务（或手动启动 mock + gateway）。
#
# 用法：
#   pwsh -File tests/run-all.ps1                    # 功能回归（快，约 1 分钟）
#   pwsh -File tests/run-all.ps1 -IncludeBenchmark  # 外加压测资产（慢，约 10 分钟）
#
# 为什么压测资产默认不跑：它们会重启网关、改后端参数、清空缓存，
# 属于"有副作用的实验"而不是"功能回归"。混在一起会让
# "跑一遍确认没坏"变得又慢又不可预期。

[CmdletBinding()]
param(
    [switch]$IncludeBenchmark
)

$ErrorActionPreference = 'Continue'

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

$summary = @()

# 调用单个测试脚本：路径一律由仓库绝对根目录拼出。
function Invoke-TestScript([string]$relativeName) {
    $path = Join-Path $RepoRoot ("tests/{0}" -f $relativeName)
    # Stream child output to the host so it cannot turn the boolean return
    # into a nonempty array that remains truthy after a failed child script.
    pwsh -NoProfile -File $path | Out-Host
    return ($LASTEXITCODE -eq 0)
}

Write-Host "`n################ 1/8 Go 单元测试与静态检查 ################" -ForegroundColor Cyan
if (-not (Get-Command go -ErrorAction SilentlyContinue) -and $env:MAAS_GATEWAY_GO_BIN) {
    # 通过环境变量提供 Go 的位置，仓库内不写入任何本机绝对路径。
    if (-not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_GO_BIN)) { throw "MAAS_GATEWAY_GO_BIN 必须是绝对路径: $env:MAAS_GATEWAY_GO_BIN" }
    $candidate = [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_GO_BIN)
    if (Test-Path $candidate) { $env:Path = (Split-Path $candidate) + ';' + $env:Path }
}
if (-not $env:GOPROXY) { $env:GOPROXY = 'https://goproxy.cn,direct' }

# Go 的包模式一律用模块路径（maas-smart-gateway/...）而不是 "./..."：
# 使用 Go 模块导入路径，不把调用者的当前目录当作路径基准。
Write-Host "`n--- 结构校验（模块边界与接口文档）---" -ForegroundColor Yellow
# 纯静态检查，不需要服务在跑，所以放在最前面：结构坏了就不必再谈功能验证。
$summary += [pscustomobject]@{ suite = 'structure-gate.ps1'; ok = (Invoke-TestScript 'structure-gate.ps1') }

Write-Host "`n--- go vet ---" -ForegroundColor Yellow
go vet maas-smart-gateway/...
$vetOk = ($LASTEXITCODE -eq 0)
$summary += [pscustomobject]@{ suite = 'go vet'; ok = $vetOk }

# -race 需要 CGO 与可用的 C 工具链。Windows 上若 mingw 版本过旧（例如 8.1），
# Go 自带的 race 运行时会因 DLL 入口点缺失而直接崩溃（exit code 0xc0000139），
# 这不是代码问题而是本机工具链问题。这里先探测一次，不可用就自动降级，
# 避免把环境限制误报成测试失败。Linux/CI 上通常可以直接跑 -race。
Write-Host "`n--- 探测 -race 可用性 ---" -ForegroundColor Yellow
$raceFlag = @('-race')
go test -race -count=1 -run TestNothingMatchesThisPattern maas-smart-gateway/internal/routing *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Host "  本机 -race 不可用（通常是 CGO 工具链版本过旧），已降级为不带竞态检测运行。" -ForegroundColor Yellow
    $raceFlag = @()
} else {
    Write-Host "  -race 可用。" -ForegroundColor Green
}

Write-Host "`n--- go test ---" -ForegroundColor Yellow
$testArgs = @('test', '-count=1') + $raceFlag + @('maas-smart-gateway/...')
go @testArgs
$testOk = ($LASTEXITCODE -eq 0)
$label = if ($raceFlag.Count -gt 0) { 'go test -race' } else { 'go test（本机不支持 -race）' }
$summary += [pscustomobject]@{ suite = $label; ok = $testOk }

Write-Host "`n################ 2/8 网关冒烟测试 ################" -ForegroundColor Cyan
$summary += [pscustomobject]@{ suite = 'smoke-p0.ps1'; ok = (Invoke-TestScript 'smoke-p0.ps1') }

Write-Host "`n################ 3/8 P1 动态调度验证 ################" -ForegroundColor Cyan
$summary += [pscustomobject]@{ suite = 'p1-routing.ps1'; ok = (Invoke-TestScript 'p1-routing.ps1') }

Write-Host "`n################ 4/8 P2 多级缓存验证 ################" -ForegroundColor Cyan
$summary += [pscustomobject]@{ suite = 'p2-cache.ps1'; ok = (Invoke-TestScript 'p2-cache.ps1') }

Write-Host "`n################ 5/8 P3 前缀亲和验证 ################" -ForegroundColor Cyan
$summary += [pscustomobject]@{ suite = 'p3-prefix.ps1'; ok = (Invoke-TestScript 'p3-prefix.ps1') }

Write-Host "`n################ 6/8 P2 防击穿（并发）验证 ################" -ForegroundColor Cyan
python (Join-Path $RepoRoot 'tests/p2_singleflight.py')
$summary += [pscustomobject]@{ suite = 'p2_singleflight.py'; ok = ($LASTEXITCODE -eq 0) }

Write-Host "`n################ 7/8 P4 可观测与可靠性验证 ################" -ForegroundColor Cyan
$summary += [pscustomobject]@{ suite = 'p4-reliability.ps1'; ok = (Invoke-TestScript 'p4-reliability.ps1') }

Write-Host "`n################ 8/8 OpenAI SDK 契约测试 ################" -ForegroundColor Cyan
python (Join-Path $RepoRoot 'tests/contract_openai_sdk.py')
$summary += [pscustomobject]@{ suite = 'contract_openai_sdk.py'; ok = ($LASTEXITCODE -eq 0) }

# ---- 以下三项是"压测资产"，不属于功能回归，默认不在一键回归里跑 ----
#
# 为什么单独列出而不是直接执行：它们各自要跑几分钟到十几分钟，
# 而且**会重启网关、改后端参数、清空缓存**——在功能回归里混入这类
# 有副作用的套件，会让"跑一遍 run_all 确认没坏"变得又慢又不可预期。
# 需要时显式加 -IncludeBenchmark 执行。
if ($IncludeBenchmark) {
    Write-Host "`n################ 9/11 负载扫描（找饱和拐点）################" -ForegroundColor Cyan
    pwsh -NoProfile -File (Join-Path $RepoRoot 'tests/p5-loadcurve.ps1') -Rates "30,40,50,60" -Duration 15s -Repeats 1
    $summary += [pscustomobject]@{ suite = 'p5-loadcurve.ps1'; ok = ($LASTEXITCODE -eq 0) }

    Write-Host "`n################ 10/11 主对照 A/B ################" -ForegroundColor Cyan
    pwsh -NoProfile -File (Join-Path $RepoRoot 'tests/p5-benchmark.ps1') -Rate 60 -Duration 20s -Rounds 2 -Concurrency 160
    $summary += [pscustomobject]@{ suite = 'p5-benchmark.ps1'; ok = ($LASTEXITCODE -eq 0) }

    Write-Host "`n################ 11/11 调度分布稳定性 ################" -ForegroundColor Cyan
    pwsh -NoProfile -File (Join-Path $RepoRoot 'tests/p5-distribution.ps1') -Rate 23 -Duration 15s -Rounds 3
    $summary += [pscustomobject]@{ suite = 'p5-distribution.ps1'; ok = ($LASTEXITCODE -eq 0) }
}

Write-Host "`n################ 汇总 ################" -ForegroundColor Cyan
foreach ($s in $summary) {
    $mark = if ($s.ok) { 'PASS' } else { 'FAIL' }
    $color = if ($s.ok) { 'Green' } else { 'Red' }
    Write-Host ("  [{0}] {1}" -f $mark, $s.suite) -ForegroundColor $color
}

$failed = ($summary | Where-Object { -not $_.ok }).Count
if ($failed -eq 0) {
    Write-Host "`n全部测试通过。" -ForegroundColor Green
    exit 0
}
Write-Host "`n有 $failed 项测试失败。" -ForegroundColor Red
exit 1
