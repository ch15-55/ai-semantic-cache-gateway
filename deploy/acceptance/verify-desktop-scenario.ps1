[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Executable,
    [Parameter(Mandatory)][string]$OutputRoot,
    [switch]$IsolatedBuildHost
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (-not $IsolatedBuildHost -or $env:GITHUB_ACTIONS -ne 'true' -or $env:RUNNER_OS -ne 'Windows') {
    throw 'Actual UI scenarios require the dedicated Windows hosted CI fixture.'
}
if (-not [IO.Path]::IsPathFullyQualified($Executable) -or -not [IO.Path]::IsPathFullyQualified($OutputRoot)) { throw 'Absolute paths required.' }
$source = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../..'))
$output = [IO.Path]::GetFullPath($OutputRoot)
if ($output.StartsWith($source + [IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase) -or (Test-Path -LiteralPath $output)) { throw 'Use a new output root outside source.' }
if (Get-Process -Name 'loadgen*' -ErrorAction SilentlyContinue) { throw 'Existing loadgen on validation host; refused.' }
$ports = @(49210,49211,49212)
$listeners = [Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners()
if (@($listeners | Where-Object {$_.Port -in $ports}).Count) { throw 'Dedicated UI fixture port is already occupied; no process will be stopped.' }
New-Item -ItemType Directory -Path "$output/private","$output/bin","$output/logs","$output/evidence" -Force | Out-Null
$private = Join-Path $output 'private'
$data = Join-Path $private 'data'
New-Item -ItemType Directory -Path $data -Force | Out-Null
$utf8 = New-Object Text.UTF8Encoding($false)
Add-Type -AssemblyName System.Drawing
Add-Type -TypeDefinition @'
public static class RouteCacheAlphaProbe {
    public static int[] Inspect(byte[] row) {
        int transparent = 0, min = 255, max = 0;
        for (int offset = 3; offset < row.Length; offset += 4) {
            int value = row[offset];
            if (value != 255) transparent++;
            if (value < min) min = value;
            if (value > max) max = value;
        }
        return new int[] { transparent, min, max };
    }
}
'@
function Write-JsonFile([string]$Path,$Value) { [IO.File]::WriteAllText($Path,($Value | ConvertTo-Json -Depth 12),$utf8) }
function New-Secret([string]$Name) {
    $value = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32)).ToLowerInvariant()
    [IO.File]::WriteAllText((Join-Path $private $Name),$value,$utf8)
    return $value
}
$managementToken = New-Secret 'management-token'
$gatewayKey = New-Secret 'gateway-key'
$gatewayAdminKey = New-Secret 'gateway-admin-key'
$ownedServices = [Collections.Generic.List[object]]::new()
$observations = [Collections.Generic.List[object]]::new()
$stage = 'build-fixture'
$failureType = $null
$stackReady = $false
$cleanupComplete = $false
$env:GOTOOLCHAIN = 'local';$env:CGO_ENABLED = '0';$env:GOOS = 'windows';$env:GOARCH = 'amd64'
$env:GOCACHE = Join-Path $output 'cache/go-build'
$env:GOMODCACHE = Join-Path $output 'cache/go-mod'
$env:ROUTECACHE_CI_UI_FIXTURE = 'routecache-ci-ui-dedicated-v1'
function Start-OwnedService([string]$Name,[string]$Program,[string[]]$Arguments,[hashtable]$Environment) {
    $info = [Diagnostics.ProcessStartInfo]::new($Program)
    $info.UseShellExecute = $false;$info.CreateNoWindow = $true
    $info.WorkingDirectory = $private
    $info.RedirectStandardOutput = $true;$info.RedirectStandardError = $true
    foreach ($argument in $Arguments) { $info.ArgumentList.Add($argument) }
    foreach ($key in $Environment.Keys) { $info.Environment[$key] = [string]$Environment[$key] }
    $process = [Diagnostics.Process]::Start($info)
    $ownedServices.Add([ordered]@{name=$Name;process=$process;stdout=$process.StandardOutput.ReadToEndAsync();stderr=$process.StandardError.ReadToEndAsync()})
    return $process
}
function Manager-Get([string]$Path) { Invoke-RestMethod -Uri ("http://127.0.0.1:49210/api/v1"+$Path) -Headers @{Authorization="Bearer $managementToken"} -TimeoutSec 8 }
function Stop-OwnedTasks {
    if (-not $stackReady) { return }
    $history = Manager-Get '/tasks?limit=50'
    foreach ($task in $history.items) {
        if ($task.state -in @('queued','running','stop_requested','draining')) {
            Invoke-RestMethod -Uri "http://127.0.0.1:49210/api/v1/tasks/$($task.id)/stop" -Method Post -ContentType 'application/json' -Body '{}' -Headers @{Authorization="Bearer $managementToken"} -TimeoutSec 8 | Out-Null
        }
    }
    $deadline = [DateTime]::UtcNow.AddSeconds(125)
    do {
        $health = Manager-Get '/health'
        if (-not $health.resource_busy -and -not $health.reconciliation_required) { return }
        Start-Sleep -Milliseconds 500
    } while ([DateTime]::UtcNow -lt $deadline)
    throw 'Owned CI task did not reach audited idle; preserve fixture evidence.'
}
function Invoke-UiRun([string]$Name,$Configuration,[string[]]$RequiredScreenshots) {
    $configPath = Join-Path $private "$Name.json"
    Write-JsonFile $configPath $Configuration
    $outDir = [string]$Configuration.output_dir
    New-Item -ItemType Directory -Path $outDir -Force | Out-Null
    $start = [DateTime]::UtcNow
    $ui = Start-Process -FilePath $Executable -ArgumentList @('--ci-ui-scenario',"`"$configPath`"") -WindowStyle Normal -PassThru -RedirectStandardOutput "$output/logs/$Name.stdout.log" -RedirectStandardError "$output/logs/$Name.stderr.log"
    if (-not $ui.WaitForExit(180000)) {
        Stop-OwnedTasks
        if (-not $ui.HasExited) { $ui.Kill();$ui.WaitForExit() }
        throw 'Native WPF scenario timed out; no success receipt inferred.'
    }
    $receiptPath = Join-Path $outDir 'scenario-receipt.json'
    if (-not (Test-Path -LiteralPath $receiptPath)) { throw "Native scenario exited without receipt (exit $($ui.ExitCode))." }
    $receipt = Get-Content -LiteralPath $receiptPath -Raw | ConvertFrom-Json
    $names = @($receipt.screenshots | ForEach-Object {$_.name})
    $missing = @($RequiredScreenshots | Where-Object {$_ -notin $names})
    $observations.Add([ordered]@{name=$Name;exit_code=$ui.ExitCode;process_id=$ui.Id;task_id=$receipt.task_id;started_at_utc=$start.ToString('o');success=$receipt.success;screenshot_count=$names.Count;missing_required_pages=$missing;actual_window_dpi=$receipt.actual_window_dpi;render_dpi=$receipt.requested_render_dpi;capture_kind=$receipt.capture_kind;windows_system_scale_verified=$false})
    if ($ui.ExitCode -ne 0 -or -not $receipt.success -or -not $receipt.steps_completed -or -not $receipt.run_report_valid -or $receipt.process_id -ne $ui.Id -or $missing.Count) { throw 'Actual WPF scenario failed; preserve its receipt and screenshots.' }
    $imageChecks = [Collections.Generic.List[object]]::new()
    foreach ($screenshot in $receipt.screenshots) {
        $name = [string]$screenshot.file
        $file = [IO.Path]::GetFullPath($(if ([IO.Path]::IsPathFullyQualified($name)) {$name} else {Join-Path $outDir $name}))
        if (-not $file.StartsWith([IO.Path]::GetFullPath($outDir)+[IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase)) { throw 'Unexpected screenshot path.' }
        if ((Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash.ToLowerInvariant() -ne $screenshot.sha256) { throw 'Screenshot identity mismatch.' }
        $bitmap = [Drawing.Bitmap]::new($file)
        try {
            $pngWidth = $bitmap.Width; $pngHeight = $bitmap.Height
            $rectangle = [Drawing.Rectangle]::new(0,0,$pngWidth,$pngHeight)
            $locked = $bitmap.LockBits($rectangle,[Drawing.Imaging.ImageLockMode]::ReadOnly,[Drawing.Imaging.PixelFormat]::Format32bppArgb)
            try {
                $rowBytes = [byte[]]::new($pngWidth*4)
                $transparent = 0; $minAlpha = 255; $maxAlpha = 0
                for ($row=0;$row -lt $pngHeight;$row++) {
                    [Runtime.InteropServices.Marshal]::Copy([IntPtr]::Add($locked.Scan0,$row*$locked.Stride),$rowBytes,0,$rowBytes.Length)
                    $alpha = [RouteCacheAlphaProbe]::Inspect($rowBytes)
                    $transparent += $alpha[0]; $minAlpha = [Math]::Min($minAlpha,$alpha[1]); $maxAlpha = [Math]::Max($maxAlpha,$alpha[2])
                }
            } finally { $bitmap.UnlockBits($locked) }
        } finally { $bitmap.Dispose() }
        $actualDpiX = [double]$screenshot.actual_window_dpi_x; $actualDpiY = [double]$screenshot.actual_window_dpi_y
        $viewportWidth = [double]$screenshot.viewport_width_dip; $viewportHeight = [double]$screenshot.viewport_height_dip
        $renderDpi = [double]$screenshot.requested_render_dpi
        $expectedPngWidth = [int][Math]::Ceiling($viewportWidth*$renderDpi/96)
        $expectedPngHeight = [int][Math]::Ceiling($viewportHeight*$renderDpi/96)
        $geometry = $receipt.geometry_verified -and $screenshot.window_geometry_verified -and $actualDpiX -gt 0 -and $actualDpiY -gt 0
        if ($geometry) {
            $outerWidthDip = [double]$screenshot.outer_width_px*96/$actualDpiX
            $outerHeightDip = [double]$screenshot.outer_height_px*96/$actualDpiY
            $clientWidthDip = [double]$screenshot.client_width_px*96/$actualDpiX
            $clientHeightDip = [double]$screenshot.client_height_px*96/$actualDpiY
            $geometry = [Math]::Abs($outerWidthDip-[double]$Configuration.width) -le 1 -and [Math]::Abs($outerHeightDip-[double]$Configuration.height) -le 1 -and [Math]::Abs($outerWidthDip-[double]$screenshot.outer_width_dip) -le 1 -and [Math]::Abs($outerHeightDip-[double]$screenshot.outer_height_dip) -le 1 -and [Math]::Abs($clientWidthDip-$viewportWidth) -le 1 -and [Math]::Abs($clientHeightDip-$viewportHeight) -le 1
        }
        $pixels = $pngWidth -eq $expectedPngWidth -and $pngHeight -eq $expectedPngHeight -and $pngWidth -eq $screenshot.pixel_width -and $pngHeight -eq $screenshot.pixel_height -and $renderDpi -eq $Configuration.render_dpi
        $imageChecks.Add([ordered]@{name=$screenshot.name;actual_png_width=$pngWidth;actual_png_height=$pngHeight;expected_png_width=$expectedPngWidth;expected_png_height=$expectedPngHeight;actual_window_dpi_x=$actualDpiX;actual_window_dpi_y=$actualDpiY;render_dpi=$renderDpi;requested_outer_width_dip=$Configuration.width;requested_outer_height_dip=$Configuration.height;viewport_width_dip=$viewportWidth;viewport_height_dip=$viewportHeight;outer_geometry_passed=[bool]$geometry;png_pixel_size_passed=[bool]$pixels;nonopaque_pixels=$transparent;minimum_alpha=$minAlpha;maximum_alpha=$maxAlpha;windows_system_scale_verified=$false})
        Write-JsonFile (Join-Path $outDir 'actual-image-validation.json') @{schema='routecache_native_png_validation_v1';checks=$imageChecks;windows_system_scale_verified=$false;render_dpi_is_system_dpi_test=$false}
        if (-not $geometry -or -not $pixels -or $transparent -ne 0) { throw 'Actual outer/client geometry, PNG dimensions or alpha failed; metadata alone is not a viewport PASS.' }
    }
    return $receipt
}
try {
    $bundle = Split-Path -Parent $Executable
    $runtimeManifestPath = Join-Path $bundle 'local-demo/runtime-manifest.json'
    $runtimeManifest = Get-Content -LiteralPath $runtimeManifestPath -Raw | ConvertFrom-Json
    if ($runtimeManifest.schema -ne 'routecache_local_demo_runtime_v1' -or $runtimeManifest.version -ne '0.3.0' -or $runtimeManifest.files.Count -ne 4) { throw 'Complete packaged runtime required for native UI evidence.' }
    foreach ($entry in $runtimeManifest.files) {
        $binary = [IO.Path]::GetFullPath((Join-Path $bundle $entry.path))
        if (-not $binary.StartsWith([IO.Path]::GetFullPath($bundle)+[IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase)) { throw 'Unsafe packaged runtime path.' }
        if ((Get-Item -LiteralPath $binary).Length -ne $entry.bytes -or (Get-FileHash -LiteralPath $binary -Algorithm SHA256).Hash.ToLowerInvariant() -ne $entry.sha256) { throw 'Packaged runtime identity mismatch.' }
        Copy-Item -LiteralPath $binary -Destination (Join-Path $output ('bin/'+[IO.Path]::GetFileName($binary)))
    }
    $gatewayConfig = Join-Path $private 'gateway.yaml'
    $yaml = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'gateway-mock.yaml') -Raw
    $yaml = $yaml.Replace('127.0.0.1:18782','127.0.0.1:49211').Replace('127.0.0.1:18783','127.0.0.1:49212')
    [IO.File]::WriteAllText($gatewayConfig,$yaml,$utf8)
    $manifestPath = Join-Path $private 'resource-manifest.json'
    $resourceId = 'ci-ui-'+[Guid]::NewGuid().ToString('N')
    Write-JsonFile $manifestPath @{schema='dedicated-installed-v1';resource_id=$resourceId;gateway_url='http://127.0.0.1:49211';mode='mock';lease_path=(Join-Path $data 'resource.lock');mock_path="$output/bin/mock-backend.exe";mock_url='http://127.0.0.1:49212';mock_model='routecache-mock'}
    $managerConfig = Join-Path $private 'manager.json'
    Write-JsonFile $managerConfig @{listen='127.0.0.1:49210';data_dir=$data;management_token_file=(Join-Path $private 'management-token');gateway_url='http://127.0.0.1:49211';gateway_key_file=(Join-Path $private 'gateway-key');gateway_admin_key_file=(Join-Path $private 'gateway-admin-key');loadgen_path="$output/bin/loadgen.exe";server_mode='dedicated';resource_manifest=$manifestPath;connector_url='http://127.0.0.1:49210';max_requests=10000;max_history=100}
    $stage = 'start-owned-stack'
    $gateway = Start-OwnedService 'gateway' "$output/bin/gateway.exe" @('-config',$gatewayConfig) @{ROUTECACHE_ACCEPTANCE_GATEWAY_KEY=$gatewayKey;ROUTECACHE_ACCEPTANCE_GATEWAY_ADMIN_KEY=$gatewayAdminKey}
    $manager = Start-OwnedService 'manager' "$output/bin/acceptance-manager.exe" @('-config',$managerConfig) @{}
    $deadline = [DateTime]::UtcNow.AddSeconds(45)
    $ready = $false
    do {
        if ($gateway.HasExited -or $manager.HasExited) { throw 'Owned UI stack exited during startup.' }
        try {
            $health = Manager-Get '/health'
            Invoke-RestMethod -Uri 'http://127.0.0.1:49211/healthz' -TimeoutSec 2 | Out-Null
            $ready = $health.mock_available -and $health.server_mode -eq 'dedicated'
        } catch { $ready = $false }
        if (-not $ready) { Start-Sleep -Milliseconds 300 }
    } while (-not $ready -and [DateTime]::UtcNow -lt $deadline)
    if (-not $ready) { throw 'Dedicated UI fixture did not become ready.' }
    $stackReady = $true
    $binaryIds = foreach ($binary in (Get-ChildItem -LiteralPath "$output/bin" -File)) { @{name=$binary.Name;bytes=$binary.Length;sha256=(Get-FileHash -LiteralPath $binary.FullName -Algorithm SHA256).Hash.ToLowerInvariant()} }
    $revision = [string]$runtimeManifest.source_commit
    Write-JsonFile "$output/evidence/fixture-identity.json" @{schema='routecache_native_ui_fixture_v1';source_git_head=$revision;resource_id=$resourceId;backend='dedicated synthetic Mock via gateway and existing Go loadgen';gateway_pid=$gateway.Id;manager_pid=$manager.Id;binaries=$binaryIds;phase='before';linux_package_e2e=$false;windows_system_scale_verified=$false}
    $required = @('01-connection','02-input-configuration','03-mock-settings','04-live-dashboard','05-request-chain','06-stop-and-accounting','07-history')
    foreach ($matrix in @(@{name='1366x768-96dpi';width=1366;height=768;dpi=96},@{name='1920x1080-96dpi';width=1920;height=1080;dpi=96},@{name='1366x768-144dpi-render';width=1366;height=768;dpi=144})) {
        $stage = 'native-ui-'+$matrix.name
        $session = Join-Path $private ($matrix.name+'.dpapi')
        $configuration = @{server_url='http://127.0.0.1:49210';token_file=(Join-Path $private 'management-token');output_dir=(Join-Path $output ('evidence/'+$matrix.name+'/full'));width=$matrix.width;height=$matrix.height;render_dpi=$matrix.dpi;phase='before';fixture_id='routecache-ci-ui-dedicated-v1';mode='full';session_file=$session}
        $receipt = Invoke-UiRun ($matrix.name+'-full') $configuration $required
        Stop-OwnedTasks
        $restart = @{}+$configuration
        $restart.mode='restart_history';$restart.output_dir=Join-Path $output ('evidence/'+$matrix.name+'/restart');$restart.expected_task_id=$receipt.task_id;$restart.previous_process_id=$receipt.process_id
        $restarted = Invoke-UiRun ($matrix.name+'-restart') $restart @('01-connection','08-history-after-process-restart')
        if ($restarted.task_id -ne $receipt.task_id -or $restarted.previous_process_id -ne $receipt.process_id -or $restarted.process_id -eq $receipt.process_id -or -not $restarted.restarted_history_verified) { throw 'Restart did not observe the same actual task from a new desktop process.' }
    }
    $stage = 'cleanup-owned-stack'
    Stop-OwnedTasks
    $cleanupComplete = $true
} catch {
    $failureType = $_.Exception.GetType().FullName
} finally {
    if ($stackReady) { try { Stop-OwnedTasks; $cleanupComplete=$true } catch { $cleanupComplete=$false } }
    if ($stackReady) {
        & python (Join-Path $PSScriptRoot 'collect-task-evidence.py') --config $managerConfig --resource $manifestPath --output "$output/evidence/server-task-evidence" --isolated-build-host
        if ($LASTEXITCODE -ne 0) { Write-JsonFile "$output/evidence/collection-failure.json" @{collector_exit_code=$LASTEXITCODE;validation_verdict='diagnostics_unavailable_no_success_inferred'} }
    }
    foreach ($service in $ownedServices) {
        $process = $service.process
        # All fixture task state/receipts are preserved before ending owned services.
        if (-not $process.HasExited) { $process.Kill($true);$process.WaitForExit() }
        foreach ($channel in @('stdout','stderr')) {
            $text = $service[$channel].GetAwaiter().GetResult()
            foreach ($secret in @($managementToken,$gatewayKey,$gatewayAdminKey)) { $text=$text.Replace($secret,'<redacted>') }
            [IO.File]::WriteAllText("$output/logs/$($service.name).$channel.log",$text,$utf8)
        }
    }
    Write-JsonFile "$output/evidence/host-scenario-receipt.json" @{schema='routecache_native_ui_host_receipt_v1';success=($null -eq $failureType -and $cleanupComplete);stage=$stage;failure_type=$failureType;cleanup_audited_idle=$cleanupComplete;scenarios=$observations;windows_system_scale_verified=$false;render144dpi_is_system_scale_test=$false;linux_package_e2e=$false;phase='before'}
}
if ($failureType -or -not $cleanupComplete) { throw "Native UI fixture failed at $stage ($failureType); keep actual evidence." }
