[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$OutputRoot,
    [switch]$IsolatedBuildHost,
    [string]$InnoCompiler
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (-not $IsolatedBuildHost) { throw 'Run only on a dedicated CI/build machine; pass -IsolatedBuildHost after resource ownership is confirmed.' }
if (-not [IO.Path]::IsPathFullyQualified($OutputRoot)) { throw 'OutputRoot must be absolute.' }
$root = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '../..'))
$output = [IO.Path]::GetFullPath($OutputRoot)
if ($output.StartsWith($root + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
    throw 'Build output/cache must be outside the source checkout.'
}
if (Get-Process -Name 'loadgen*' -ErrorAction SilentlyContinue) { throw 'A loadgen process is active on this host. Build refused.' }
$lock = Get-Content -LiteralPath (Join-Path $PSScriptRoot 'tools.lock.json') -Raw | ConvertFrom-Json
$version = $lock.product_version
New-Item -ItemType Directory -Path $output -Force | Out-Null
& python (Join-Path $PSScriptRoot 'verify-source.py') --source $root --receipt (Join-Path $output 'source-verification.json') --isolated-build-host
if ($LASTEXITCODE -ne 0) { throw 'Source identity/lineage verification failed before compilation.' }
$payload = Join-Path $output "routecache-desktop-$version-win-x64"
if (Test-Path -LiteralPath $payload) { throw "Output already exists; use a fresh build root: $payload" }
New-Item -ItemType Directory -Path $payload -Force | Out-Null
$sourceReceipt = Get-Content -LiteralPath (Join-Path $output 'source-verification.json') -Raw | ConvertFrom-Json
$revision = [string]$sourceReceipt.base_commit
$runtime = Join-Path $payload 'local-demo'
New-Item -ItemType Directory -Path $runtime -Force | Out-Null
$env:GOTOOLCHAIN = 'local'; $env:CGO_ENABLED = '0'; $env:GOOS = 'windows'; $env:GOARCH = 'amd64'
$env:GOCACHE = Join-Path $output 'cache/go-build'
$env:GOMODCACHE = Join-Path $output 'cache/go-mod'
$goVersion = (& go env GOVERSION).Trim()
if ($LASTEXITCODE -ne 0 -or $goVersion -ne "go$($lock.go_version)") { throw "Expected pinned Go $($lock.go_version), found $goVersion" }
Push-Location -LiteralPath $root
try {
    foreach ($build in @(@('gateway','./cmd/gateway'),@('loadgen','./tools/loadgen'),@('mock-backend','./services/mock-backend'))) {
        $flags = "-s -w -X main.version=$version"
        if ($build[0] -eq 'loadgen') { $flags += " -X main.sourceRevision=$revision" }
        & go build -trimpath -buildvcs=false -ldflags $flags -o (Join-Path $runtime "$($build[0]).exe") $build[1]
        if ($LASTEXITCODE -ne 0) { throw "Bundled Windows runtime build failed: $($build[0])" }
    }
} finally { Pop-Location }
Push-Location -LiteralPath (Join-Path $root 'services/acceptance-manager')
try {
    & go build -trimpath -buildvcs=false -ldflags '-s -w' -o (Join-Path $runtime 'acceptance-manager.exe') .
    if ($LASTEXITCODE -ne 0) { throw 'Bundled Windows manager build failed.' }
} finally { Pop-Location }
Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'gateway-desktop-mock.yaml') -Destination (Join-Path $runtime 'gateway-mock.yaml')
& python (Join-Path $PSScriptRoot 'runtime_manifest.py') --payload $payload --source-receipt (Join-Path $output 'source-verification.json') --version $version
if ($LASTEXITCODE -ne 0) { throw 'Actual bundled runtime manifest failed.' }
$sdkContext = Join-Path $output 'tool-context'
New-Item -ItemType Directory -Path $sdkContext -Force | Out-Null
@{sdk=@{version=$lock.dotnet_sdk;rollForward='disable'}} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $sdkContext 'global.json') -Encoding utf8
$env:DOTNET_CLI_TELEMETRY_OPTOUT = '1'
$env:DOTNET_SKIP_FIRST_TIME_EXPERIENCE = '1'
$env:NUGET_PACKAGES = Join-Path $output 'cache/nuget'
$env:DOTNET_CLI_HOME = Join-Path $output 'cache/dotnet-home'
$project = Join-Path $root 'desktop/RouteCache.Desktop/RouteCache.Desktop.csproj'
Push-Location -LiteralPath $sdkContext
try {
$sdk = (& dotnet --version).Trim()
if ($LASTEXITCODE -ne 0 -or $sdk -ne $lock.dotnet_sdk) { throw "Expected .NET SDK $($lock.dotnet_sdk), found $sdk" }
& dotnet publish $project -c Release -r win-x64 --self-contained true -o $payload `
    '-p:PublishSingleFile=false' '-p:PublishTrimmed=false' '-p:DebugType=None' '-p:DebugSymbols=false' `
    "-p:RuntimeFrameworkVersion=$($lock.dotnet_runtime)" "-p:Version=$version" `
    '-p:ContinuousIntegrationBuild=true' "-p:PathMap=$root=/_/src"
if ($LASTEXITCODE -ne 0) { throw 'Self-contained WPF publish failed.' }
}
finally { Pop-Location }
foreach ($required in @('RouteCache.Desktop.exe','coreclr.dll','wpfgfx_cor3.dll','PresentationFramework.dll','Assets/routecache.ico')) {
    if (-not (Test-Path -LiteralPath (Join-Path $payload $required))) { throw "Self-contained payload is missing $required" }
}
Copy-Item -LiteralPath (Join-Path $root 'docs/desktop-acceptance/guides/judge-quickstart.md') -Destination (Join-Path $payload 'READ-ME-FIRST.md')
Copy-Item -LiteralPath (Join-Path $root 'docs/desktop-acceptance/guides/mock-demo.md') -Destination (Join-Path $payload 'MOCK-DEMO.md')
Copy-Item -LiteralPath (Join-Path $root 'docs/desktop-acceptance/guides/local-models.md') -Destination (Join-Path $payload 'LOCAL-MODELS.md')
Copy-Item -LiteralPath (Join-Path $root 'docs/desktop-acceptance/guides/standard-admission.md') -Destination (Join-Path $payload 'STANDARD-ADMISSION.md')
Copy-Item -LiteralPath (Join-Path $root 'docs/desktop-acceptance/dependencies.md') -Destination (Join-Path $payload 'DEPENDENCIES.md')
Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'tools.lock.json') -Destination $payload
$notices = Join-Path $payload 'licenses'
New-Item -ItemType Directory -Path $notices -Force | Out-Null
& python (Join-Path $PSScriptRoot 'collect-go-licenses.py') --source $root --payload $payload
if ($LASTEXITCODE -ne 0) { throw 'Go runtime redistribution notices failed.' }
$dotnetRoot = Split-Path -Parent (Get-Command dotnet).Source
foreach ($notice in @('LICENSE.txt','ThirdPartyNotices.txt')) {
    $noticePath = Join-Path $dotnetRoot $notice
    if (-not (Test-Path -LiteralPath $noticePath)) { throw "Missing .NET redistribution notice: $notice" }
    Copy-Item -LiteralPath $noticePath -Destination (Join-Path $notices "dotnet-$notice")
}
if (-not $InnoCompiler) {
    $toolRoot = Join-Path $output 'tools/inno-6.5.3'
    $download = Join-Path $output 'tools/innosetup-6.5.3.exe'
    New-Item -ItemType Directory -Path (Split-Path -Parent $download) -Force | Out-Null
    Invoke-WebRequest -Uri $lock.inno_setup.url -OutFile $download
    if ((Get-FileHash -LiteralPath $download -Algorithm SHA256).Hash.ToLowerInvariant() -ne $lock.inno_setup.sha256) {
        throw 'Inno Setup download SHA256 mismatch.'
    }
    $install = Start-Process -FilePath $download -ArgumentList @('/VERYSILENT','/SUPPRESSMSGBOXES','/NORESTART','/CURRENTUSER',"/DIR=`"$toolRoot`"") -WindowStyle Hidden -Wait -PassThru
    if ($install.ExitCode -ne 0) { throw "Inno Setup bootstrap failed: $($install.ExitCode)" }
    $InnoCompiler = Join-Path $toolRoot 'ISCC.exe'
}
if (-not [IO.Path]::IsPathFullyQualified($InnoCompiler) -or -not (Test-Path -LiteralPath $InnoCompiler)) { throw 'InnoCompiler must be an existing absolute path.' }
$innoLicense = Join-Path (Split-Path -Parent $InnoCompiler) 'license.txt'
if (-not (Test-Path -LiteralPath $innoLicense)) { throw 'Missing Inno Setup redistribution license.' }
Copy-Item -LiteralPath $innoLicense -Destination (Join-Path $notices 'inno-setup-LICENSE.txt')
& python (Join-Path $PSScriptRoot 'release_manifest.py') --source $root --payload $payload --platform win-x64
if ($LASTEXITCODE -ne 0) { throw 'Manifest generation or payload audit failed.' }
$portable = Join-Path $output "routecache-desktop-$version-win-x64-portable.zip"
Compress-Archive -LiteralPath $payload -DestinationPath $portable -CompressionLevel Optimal
& $InnoCompiler "/DPayloadDir=$payload" "/DOutputDir=$output" "/DProductVersion=$version" (Join-Path $PSScriptRoot 'desktop.iss')
if ($LASTEXITCODE -ne 0) { throw 'Installer compilation failed.' }
$packages = @($portable, (Join-Path $output "routecache-desktop-$version-win-x64-setup.exe"))
$inventory = foreach ($file in $packages) {
    $item = Get-Item -LiteralPath $file
    [ordered]@{name=$item.Name; version=$version; platform='win-x64'; bytes=$item.Length; sha256=(Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash.ToLowerInvariant(); status='candidate-internal-review'; signed=$false}
}
$inventory | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $output 'desktop-packages.json') -Encoding utf8
$packages | ForEach-Object { $hash = (Get-FileHash -LiteralPath $_ -Algorithm SHA256).Hash.ToLowerInvariant(); "$hash  $([IO.Path]::GetFileName($_))" } | Set-Content -LiteralPath (Join-Path $output 'desktop-SHA256SUMS') -Encoding ascii
Write-Output (Join-Path $output 'desktop-packages.json')
