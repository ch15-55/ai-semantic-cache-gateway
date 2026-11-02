[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Installer,
    [Parameter(Mandatory)][string]$ScratchRoot,
    [switch]$IsolatedBuildHost
)
$ErrorActionPreference = 'Stop'
if (-not $IsolatedBuildHost) { throw 'Installation checks require a dedicated Windows validation host.' }
if (-not [IO.Path]::IsPathFullyQualified($Installer) -or -not [IO.Path]::IsPathFullyQualified($ScratchRoot)) { throw 'Absolute paths required.' }
$destination = Join-Path $ScratchRoot 'installed-desktop'
if (Test-Path -LiteralPath $destination) { throw 'Use a fresh scratch directory.' }
New-Item -ItemType Directory -Path $ScratchRoot -Force | Out-Null
$install = Start-Process -FilePath $Installer -ArgumentList @('/VERYSILENT','/SUPPRESSMSGBOXES','/NORESTART',"/DIR=`"$destination`"",'/TASKS=desktopicon') -WindowStyle Hidden -Wait -PassThru
if ($install.ExitCode -ne 0) { throw "Install failed: $($install.ExitCode)" }
if (-not (Test-Path -LiteralPath (Join-Path $destination 'RouteCache.Desktop.exe'))) { throw 'Installed executable missing.' }
$manifest = Get-Content -LiteralPath (Join-Path $destination 'local-demo/runtime-manifest.json') -Raw | ConvertFrom-Json
if ($manifest.schema -ne 'routecache_local_demo_runtime_v1' -or $manifest.version -ne '0.3.0' -or $manifest.files.Count -ne 4) { throw 'Installed complete Mock runtime manifest missing.' }
foreach ($entry in @($manifest.files) + @($manifest.gateway_config)) {
    $path = [IO.Path]::GetFullPath((Join-Path $destination $entry.path))
    if (-not $path.StartsWith([IO.Path]::GetFullPath($destination)+[IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase)) { throw 'Runtime manifest path escaped installation.' }
    if ((Get-Item -LiteralPath $path).Length -ne $entry.bytes -or (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant() -ne $entry.sha256) { throw 'Installed runtime bytes/hash mismatch.' }
}
$uninstaller = Join-Path $destination 'unins000.exe'
if (-not (Test-Path -LiteralPath $uninstaller)) { throw 'Uninstall entry missing.' }
$shortcut = Join-Path ([Environment]::GetFolderPath('Programs')) 'RouteCache Gateway.lnk'
if (-not (Test-Path -LiteralPath $shortcut)) { throw 'Start menu shortcut missing.' }
$sentinel = Join-Path $ScratchRoot 'user-export-sentinel.txt'
'User data must survive uninstall.' | Set-Content -LiteralPath $sentinel
$sessionRoot = Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) 'RouteCache/Desktop'
New-Item -ItemType Directory -Path $sessionRoot -Force | Out-Null
$sessionSentinel = Join-Path $sessionRoot 'installer-retention-sentinel.txt'
if (Test-Path -LiteralPath $sessionSentinel) { throw 'Use a fresh dedicated validation profile.' }
'User session directory must survive upgrade and uninstall.' | Set-Content -LiteralPath $sessionSentinel
$sessionHash = (Get-FileHash -LiteralPath $sessionSentinel -Algorithm SHA256).Hash
# Re-running the same installer exercises the stable AppId upgrade path.
$upgrade = Start-Process -FilePath $Installer -ArgumentList @('/VERYSILENT','/SUPPRESSMSGBOXES','/NORESTART',"/DIR=`"$destination`"") -WindowStyle Hidden -Wait -PassThru
if ($upgrade.ExitCode -ne 0) { throw "Upgrade failed: $($upgrade.ExitCode)" }
if ((Get-FileHash -LiteralPath $sessionSentinel -Algorithm SHA256).Hash -ne $sessionHash) { throw 'Session data changed during upgrade.' }
$remove = Start-Process -FilePath $uninstaller -ArgumentList @('/VERYSILENT','/SUPPRESSMSGBOXES','/NORESTART') -WindowStyle Hidden -Wait -PassThru
if ($remove.ExitCode -ne 0) { throw "Uninstall failed: $($remove.ExitCode)" }
if (Test-Path -LiteralPath (Join-Path $destination 'RouteCache.Desktop.exe')) { throw 'Owned executable remained after uninstall.' }
if (-not (Test-Path -LiteralPath $sentinel)) { throw 'User export sentinel was removed.' }
if ((Get-FileHash -LiteralPath $sessionSentinel -Algorithm SHA256).Hash -ne $sessionHash) { throw 'Session data changed during uninstall.' }
[ordered]@{schema='routecache_desktop_install_receipt_v1';version='0.3.0';source_commit=$manifest.source_commit;runtime_hashes_verified=$true;install=$install.ExitCode;upgrade=$upgrade.ExitCode;uninstall=$remove.ExitCode;install_exit_code=$install.ExitCode;upgrade_exit_code=$upgrade.ExitCode;uninstall_exit_code=$remove.ExitCode;install_passed=($install.ExitCode -eq 0);upgrade_passed=($upgrade.ExitCode -eq 0);uninstall_passed=($remove.ExitCode -eq 0);upgrade_scope='same-version; stable AppId retained from 0.2.0';start_menu_shortcut=$true;user_export_preserved=$true;user_session_directory_preserved=$true;ui_workflow='pending-independent-interaction-validation'} | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $ScratchRoot 'desktop-install-receipt.json') -Encoding utf8
