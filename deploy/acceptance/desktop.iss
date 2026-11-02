#ifndef PayloadDir
  #error PayloadDir must be supplied by build-desktop.ps1
#endif
#ifndef OutputDir
  #error OutputDir must be supplied by build-desktop.ps1
#endif
#ifndef ProductVersion
  #define ProductVersion "0.3.0"
#endif

[Setup]
AppId={{67A64DD6-D0FB-44DC-B3FC-68687AB0B428}
AppName=RouteCache Gateway 验收客户端
AppVersion={#ProductVersion}
AppVerName=RouteCache Gateway {#ProductVersion} 候选版
AppPublisher=RouteCache Gateway contributors
DefaultDirName={localappdata}\Programs\RouteCache Gateway
DefaultGroupName=RouteCache Gateway
PrivilegesRequired=lowest
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
MinVersion=10.0.17763
OutputDir={#OutputDir}
OutputBaseFilename=routecache-desktop-{#ProductVersion}-win-x64-setup
SetupIconFile={#PayloadDir}\Assets\routecache.ico
UninstallDisplayIcon={app}\RouteCache.Desktop.exe
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
DisableProgramGroupPage=yes
UsePreviousAppDir=yes
CloseApplications=no
RestartApplications=no
Uninstallable=yes
VersionInfoDescription=RouteCache Gateway desktop acceptance candidate
VersionInfoProductName=RouteCache Gateway
VersionInfoVersion={#ProductVersion}.0

[Languages]
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "Create a desktop shortcut"; GroupDescription: "Shortcuts:"; Flags: unchecked

[Files]
Source: "{#PayloadDir}\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{autoprograms}\RouteCache Gateway"; Filename: "{app}\RouteCache.Desktop.exe"; WorkingDir: "{app}"
Name: "{autodesktop}\RouteCache Gateway"; Filename: "{app}\RouteCache.Desktop.exe"; WorkingDir: "{app}"; Tasks: desktopicon
Name: "{autoprograms}\Uninstall RouteCache Gateway"; Filename: "{uninstallexe}"

[Run]
Filename: "{app}\RouteCache.Desktop.exe"; Description: "Open RouteCache Gateway"; Flags: nowait postinstall skipifsilent

; The installer never removes the user's DPAPI settings or exported reports.
; Inno Setup records the installed file ownership; no recursive wildcard delete.

[Code]
function RuntimeDescriptorExists(): Boolean;
begin
  Result := FileExists(ExpandConstant('{localappdata}\RouteCache\Desktop\MockDemo\runtime.json'));
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
begin
  Result := '';
  if RuntimeDescriptorExists() then
    Result := 'Close the local Mock services from the desktop application while idle before installing or upgrading. An unresolved runtime marker must be reviewed; this installer never stops or adopts its processes.';
end;

function InitializeUninstall(): Boolean;
begin
  Result := not RuntimeDescriptorExists();
  if not Result then
    MsgBox('Close the local Mock services from the desktop application while idle before uninstalling. Session files and exported reports are retained.', mbError, MB_OK);
end;
