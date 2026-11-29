# Final-site preflight. This script is intentionally read-only except for its
# JSON record under the artifacts directory. It does not run a scored workload.

[CmdletBinding()]
param(
    [string]$Config = 'config/final.example.yaml',
    [Parameter(Mandatory)] [string]$GatewayUrl,
    [Parameter(Mandatory)] [string]$DirectUrl,
    [Parameter(Mandatory)] [string]$Model,
    [string]$GatewayKey = $env:MAAS_GATEWAY_FINAL_API_KEY,
    [string]$GatewayAdminKey = $env:MAAS_GATEWAY_FINAL_ADMIN_KEY,
    [string]$DirectKey = '',
    [string]$GatewayExe = '',
    [switch]$RequireMetrics,
    [switch]$RequirePrefixMetric,
    [switch]$ProbeInference
)

$ErrorActionPreference = 'Stop'

if ($env:MAAS_GATEWAY_PROJECT_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_PROJECT_ROOT)) {
    throw 'MAAS_GATEWAY_PROJECT_ROOT must be an absolute path.'
}
$RepoRoot = if ($env:MAAS_GATEWAY_PROJECT_ROOT) {
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_PROJECT_ROOT)
} else {
    Split-Path -Parent $PSScriptRoot
}
if (-not [System.IO.Path]::IsPathRooted($RepoRoot)) { throw 'Repository root must be an absolute path.' }
if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT -and -not [System.IO.Path]::IsPathRooted($env:MAAS_GATEWAY_ARTIFACTS_ROOT)) {
    throw 'MAAS_GATEWAY_ARTIFACTS_ROOT must be an absolute path.'
}
$ArtifactsDir = if ($env:MAAS_GATEWAY_ARTIFACTS_ROOT) {
    [System.IO.Path]::GetFullPath($env:MAAS_GATEWAY_ARTIFACTS_ROOT)
} else {
    Join-Path $RepoRoot 'artifacts'
}
$ConfigPath = if ([System.IO.Path]::IsPathRooted($Config)) { $Config } else { Join-Path $RepoRoot $Config }
$ConfigPath = [System.IO.Path]::GetFullPath($ConfigPath)
if (-not (Test-Path $ConfigPath)) { throw "Configuration not found: $ConfigPath" }

function Join-Url([string]$Base, [string]$Path) {
    return ($Base.TrimEnd('/') + '/' + $Path.TrimStart('/'))
}

function Get-Headers([string]$Key) {
    if ([string]::IsNullOrWhiteSpace($Key)) { return @{} }
    return @{ Authorization = "Bearer $Key" }
}

function Invoke-Get([string]$Name, [string]$Uri, [hashtable]$Headers) {
    try {
        $response = Invoke-WebRequest -Uri $Uri -Headers $Headers -TimeoutSec 15
        return [pscustomobject]@{ name = $Name; ok = $true; status = [int]$response.StatusCode; detail = '' ; body = $response.Content }
    } catch {
        return [pscustomobject]@{ name = $Name; ok = $false; status = 0; detail = $_.Exception.Message; body = '' }
    }
}

function Require-Ok($Result) {
    if (-not $Result.ok) { throw "$($Result.name) failed: $($Result.detail)" }
    Write-Host ("  [OK] {0} ({1})" -f $Result.name, $Result.status) -ForegroundColor Green
}

Write-Host "`n========== Final-site preflight ==========" -ForegroundColor Cyan
Write-Host "Config: $ConfigPath"
Write-Host "Model:  $Model"

if (-not $GatewayExe) { $GatewayExe = Join-Path $RepoRoot 'bin/gateway.exe' }
if (-not [System.IO.Path]::IsPathRooted($GatewayExe)) { $GatewayExe = Join-Path $RepoRoot $GatewayExe }
$GatewayExe = [System.IO.Path]::GetFullPath($GatewayExe)
if (-not (Test-Path $GatewayExe)) { throw "Gateway executable not found: $GatewayExe. Build it before preflight." }

Write-Host "[1/6] Validating configuration..." -ForegroundColor Yellow
& $GatewayExe -config $ConfigPath -check-config
if ($LASTEXITCODE -ne 0) { throw 'Gateway configuration validation failed.' }

$GatewayHeaders = Get-Headers $GatewayKey
$AdminHeaders = Get-Headers $(if ($GatewayAdminKey) { $GatewayAdminKey } else { $GatewayKey })
$DirectHeaders = Get-Headers $DirectKey

Write-Host "[2/6] Checking gateway liveness and readiness..." -ForegroundColor Yellow
Require-Ok (Invoke-Get 'gateway /healthz' (Join-Url $GatewayUrl '/healthz') @{})
Require-Ok (Invoke-Get 'gateway /readyz' (Join-Url $GatewayUrl '/readyz') @{})

Write-Host "[3/6] Checking gateway model identity..." -ForegroundColor Yellow
$models = Invoke-Get 'gateway /v1/models' (Join-Url $GatewayUrl '/v1/models') $GatewayHeaders
Require-Ok $models
try {
    $modelIds = @((ConvertFrom-Json $models.body).data | ForEach-Object { $_.id })
} catch { throw "Gateway /v1/models did not return an OpenAI-compatible model list: $($_.Exception.Message)" }
if ($modelIds -notcontains $Model) { throw "Expected model '$Model' is not exposed by the gateway. Found: $($modelIds -join ', ')" }
Write-Host "  [OK] Expected model is exposed." -ForegroundColor Green

Write-Host "[4/6] Checking direct Baseline backend..." -ForegroundColor Yellow
$directHealth = Invoke-Get 'direct backend /health' (Join-Url $DirectUrl '/health') $DirectHeaders
if (-not $directHealth.ok) {
    $directHealth = Invoke-Get 'direct backend /v1/models' (Join-Url $DirectUrl '/v1/models') $DirectHeaders
}
Require-Ok $directHealth

$metricResult = $null
if ($RequireMetrics -or $RequirePrefixMetric) {
    Write-Host "[5/6] Checking gateway metrics..." -ForegroundColor Yellow
    $metricResult = Invoke-Get 'gateway /metrics' (Join-Url $GatewayUrl '/metrics') @{}
    Require-Ok $metricResult
    if ($RequirePrefixMetric -and $metricResult.body -notmatch '(?i)prefix|cached[_-]?tokens') {
        throw 'Gateway metrics do not expose a prefix-cache-related series. Verify the backend adapter and metric mapping before scoring.'
    }
    if ($RequirePrefixMetric) { Write-Host '  [OK] Prefix-cache-related metric series found.' -ForegroundColor Green }
} else {
    Write-Host '[5/6] Metric probe skipped. Use -RequireMetrics for scored-run preflight.' -ForegroundColor DarkYellow
}

if ($ProbeInference) {
    Write-Host "[6/6] Sending one-token streaming probes..." -ForegroundColor Yellow
    $payload = @{ model = $Model; messages = @(@{ role = 'user'; content = 'Reply with OK.' }); max_tokens = 1; temperature = 0; stream = $true } | ConvertTo-Json -Depth 6
    foreach ($target in @(@('gateway inference', $GatewayUrl, $GatewayHeaders), @('direct inference', $DirectUrl, $DirectHeaders))) {
        try {
            $response = Invoke-WebRequest -Uri (Join-Url $target[1] '/v1/chat/completions') -Method Post -Headers $target[2] -ContentType 'application/json' -Body $payload -TimeoutSec 60
            if ($response.StatusCode -ne 200 -or [string]::IsNullOrWhiteSpace($response.Content)) { throw "unexpected HTTP $($response.StatusCode)" }
            Write-Host ("  [OK] {0}" -f $target[0]) -ForegroundColor Green
        } catch { throw "$($target[0]) probe failed: $($_.Exception.Message)" }
    }
} else {
    Write-Host '[6/6] Inference probe skipped. Use -ProbeInference only after access is approved.' -ForegroundColor DarkYellow
}

New-Item -ItemType Directory -Force -Path $ArtifactsDir | Out-Null
$record = [pscustomobject]@{
    generated_at = (Get-Date).ToString('o')
    config_sha256 = (Get-FileHash $ConfigPath -Algorithm SHA256).Hash
    gateway_url = $GatewayUrl
    direct_url = $DirectUrl
    model = $Model
    metrics_required = [bool]($RequireMetrics -or $RequirePrefixMetric)
    prefix_metric_required = [bool]$RequirePrefixMetric
    inference_probed = [bool]$ProbeInference
}
$recordPath = Join-Path $ArtifactsDir 'final-preflight.json'
$record | ConvertTo-Json -Depth 4 | Set-Content -Path $recordPath -Encoding UTF8
Write-Host "`nPreflight passed. Record: $recordPath" -ForegroundColor Cyan
