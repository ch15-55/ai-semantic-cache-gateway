[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Installer,
    [Parameter(Mandatory)][string]$OutputRoot,
    [switch]$IsolatedBuildHost
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (-not $IsolatedBuildHost -or $env:GITHUB_ACTIONS -ne 'true' -or $env:RUNNER_OS -ne 'Windows') { throw 'Use the dedicated Windows hosted validation fixture.' }
if (-not [IO.Path]::IsPathFullyQualified($Installer) -or -not [IO.Path]::IsPathFullyQualified($OutputRoot)) { throw 'Absolute paths required.' }
if (Test-Path -LiteralPath $OutputRoot) { throw 'Use a fresh output root.' }
New-Item -ItemType Directory -Path "$OutputRoot/logs","$OutputRoot/evidence" -Force | Out-Null
$installed = Join-Path $OutputRoot 'installed'
$install = Start-Process -FilePath $Installer -ArgumentList @('/VERYSILENT','/SUPPRESSMSGBOXES','/NORESTART',"/DIR=`"$installed`"") -WindowStyle Hidden -Wait -PassThru
if ($install.ExitCode -ne 0) { throw 'Dedicated Mock demo install failed.' }
$app = Join-Path $installed 'RouteCache.Desktop.exe'
$runtime = Get-Content -LiteralPath (Join-Path $installed 'local-demo/runtime-manifest.json') -Raw | ConvertFrom-Json
$releasePath = Join-Path $installed 'release-manifest.json'
$release = Get-Content -LiteralPath $releasePath -Raw | ConvertFrom-Json
if ($release.version -ne '0.3.0' -or $release.source_commit -ne $runtime.source_commit) { throw 'Installed application and bundled runtime have different candidate identities.' }
foreach ($entry in $release.files) {
    $path = [IO.Path]::GetFullPath((Join-Path $installed $entry.path))
    if (-not $path.StartsWith([IO.Path]::GetFullPath($installed)+[IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase)) { throw 'Release manifest escaped installed payload.' }
    if ((Get-Item -LiteralPath $path).Length -ne $entry.bytes -or (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant() -ne $entry.sha256) { throw 'Installed complete application payload identity mismatch.' }
}
$releaseHash = (Get-FileHash -LiteralPath $releasePath -Algorithm SHA256).Hash.ToLowerInvariant()
$env:ROUTECACHE_CI_UI_FIXTURE = 'routecache-ci-ui-dedicated-v1'
$uiOutput = Join-Path $OutputRoot 'native-ui'
$ui = Start-Process -FilePath $app -ArgumentList @('--ci-mock-demo-scenario',"`"$uiOutput`"") -WindowStyle Normal -PassThru -RedirectStandardOutput "$OutputRoot/logs/mock-demo-ui.stdout.log" -RedirectStandardError "$OutputRoot/logs/mock-demo-ui.stderr.log"
if (-not $ui.WaitForExit(240000)) { throw 'Installed native Mock demo scenario timed out; evidence retained without a success inference.' }
$receiptPath = Join-Path $uiOutput 'mock-demo-scenario-receipt.json'
$receipt = Get-Content -LiteralPath $receiptPath -Raw | ConvertFrom-Json
if ($ui.ExitCode -ne 0 -or -not $receipt.success -or $receipt.process_id -ne $ui.Id -or $receipt.version -ne '0.3.0') { throw 'Installed native Mock demo scenario failed.' }
foreach ($check in @('visible_entry','limits','specific_startup_failure','runtime_ready','default_scenario_plans','preview','native_observations','stop_drained','export','history','runtime_shutdown')) {
    if ($receipt.checks.$check -ne $true) { throw "Missing actual native UI check: $check" }
}
if (@($receipt.screenshots).Count -lt 1) { throw 'Native Mock demo screenshots missing.' }
foreach ($shot in $receipt.screenshots) {
    $path = [IO.Path]::GetFullPath((Join-Path $uiOutput $shot.file))
    if (-not $path.StartsWith([IO.Path]::GetFullPath($uiOutput)+[IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase)) { throw 'Screenshot path escaped evidence root.' }
    if ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant() -ne $shot.sha256) { throw 'Actual native screenshot hash mismatch.' }
}
& python (Join-Path $PSScriptRoot 'verify-mock-demo.py') --bundle $installed --output (Join-Path $OutputRoot 'http') --isolated-build-host 2>&1 | Tee-Object "$OutputRoot/logs/mock-demo-http.log"
if ($LASTEXITCODE -ne 0) { throw 'Installed four-scenario Mock HTTP validation failed; preserve the complete observations.' }
$http = Get-Content -LiteralPath (Join-Path $OutputRoot 'http/evidence/mock-demo-http-receipt.json') -Raw | ConvertFrom-Json
if (-not $http.success -or $http.source_commit -ne $runtime.source_commit) { throw 'Mock runtime receipts do not match the actual installed candidate.' }
$remove = Start-Process -FilePath (Join-Path $installed 'unins000.exe') -ArgumentList @('/VERYSILENT','/SUPPRESSMSGBOXES','/NORESTART') -WindowStyle Hidden -Wait -PassThru
if ($remove.ExitCode -ne 0) { throw 'Idle dedicated Mock demo uninstall failed.' }
[ordered]@{schema='routecache_installed_mock_demo_receipt_v1';version='0.3.0';source_commit=$runtime.source_commit;release_manifest_sha256=$releaseHash;complete_installed_payload_verified=$true;success=$true;native_ui=$receipt.success;four_http_scenarios=$http.success;install_exit_code=$install.ExitCode;uninstall_exit_code=$remove.ExitCode;formal_acceptance=$false;windows_system_scale_verified=$false} | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath (Join-Path $OutputRoot 'evidence/installed-mock-demo-receipt.json') -Encoding utf8
