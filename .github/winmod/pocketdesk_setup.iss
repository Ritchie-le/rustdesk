; PocketDesk Windows x64 Standard Overwrite Installer (Inno Setup 6)
; Ensures a single canonical install path (C:\Program Files\PocketDesk\PocketDesk.exe),
; gracefully tears down WireGuard + stops PocketDesk service + cleans residual processes
; before overwriting files, preventing version/DLL/service mismatches.

#ifndef AppVersion
  #define AppVersion "4.5.0"
#endif
#ifndef VersionTag
  #define VersionTag "v4.5"
#endif
#ifndef SourceDir
  #define SourceDir "..\..\pocketdesk"
#endif
#ifndef IconFile
  #define IconFile "..\..\flutter\windows\runner\resources\app_icon.ico"
#endif

[Setup]
AppId={{9F8B4C3E-2D7A-4A51-B8E1-7C64A9E3D012}
AppName=PocketDesk
AppVersion={#AppVersion}
AppVerName=PocketDesk {#VersionTag} ({#AppVersion})
AppPublisher=PocketDesk
DefaultDirName={autopf}\PocketDesk
DefaultGroupName=PocketDesk
DisableProgramGroupPage=yes
UsePreviousAppDir=yes
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
PrivilegesRequired=admin
OutputBaseFilename=PocketDesk-Setup-x64-{#VersionTag}
SetupIconFile={#IconFile}
UninstallDisplayIcon={app}\PocketDesk.exe
UninstallDisplayName=PocketDesk {#VersionTag}
Compression=lzma2/normal
SolidCompression=yes
WizardStyle=modern
CloseApplications=no
RestartApplications=no
VersionInfoVersion={#AppVersion}.0
VersionInfoProductName=PocketDesk
VersionInfoCompany=PocketDesk
VersionInfoDescription=PocketDesk Remote Desktop Installer

[Languages]
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "Create a desktop shortcut (PocketDesk)"; GroupDescription: "Additional shortcuts:"

[Files]
Source: "{#SourceDir}\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{autoprograms}\PocketDesk"; Filename: "{app}\PocketDesk.exe"
Name: "{autodesktop}\PocketDesk"; Filename: "{app}\PocketDesk.exe"; Tasks: desktopicon

[Registry]
Root: HKLM; Subkey: "Software\PocketDesk\InstallState\PocketDesk"; ValueType: string; ValueName: "InstallLocation"; ValueData: "{app}"; Flags: uninsdeletekey
Root: HKLM; Subkey: "Software\PocketDesk\InstallState\PocketDesk"; ValueType: string; ValueName: "Version"; ValueData: "{#AppVersion}"
Root: HKCR; Subkey: "pocketdesk"; ValueType: string; ValueName: ""; ValueData: "URL:PocketDesk Protocol"; Flags: uninsdeletekey
Root: HKCR; Subkey: "pocketdesk"; ValueType: string; ValueName: "URL Protocol"; ValueData: ""
Root: HKCR; Subkey: "pocketdesk\shell\open\command"; ValueType: string; ValueName: ""; ValueData: """{app}\PocketDesk.exe"" ""%1"""

[Run]
Filename: "{app}\PocketDesk.exe"; Parameters: "--install-service"; Flags: runhidden waituntilterminated; StatusMsg: "Registering PocketDesk service..."
Filename: "{app}\PocketDesk.exe"; Description: "Launch PocketDesk {#VersionTag}"; Flags: nowait postinstall skipifsilent

[UninstallRun]
Filename: "sc.exe"; Parameters: "stop PocketDeskWGTunnel"; Flags: runhidden waituntilterminated; RunOnceId: "StopWgSvc"
Filename: "sc.exe"; Parameters: "stop PocketDesk"; Flags: runhidden waituntilterminated; RunOnceId: "StopPdSvc"
Filename: "{app}\PocketDesk.exe"; Parameters: "--uninstall-service"; Flags: runhidden waituntilterminated; RunOnceId: "UninstPdSvc"
Filename: "taskkill.exe"; Parameters: "/F /IM wg-socks.exe"; Flags: runhidden waituntilterminated; RunOnceId: "KillWg"
Filename: "taskkill.exe"; Parameters: "/F /IM PocketDesk.exe"; Flags: runhidden waituntilterminated; RunOnceId: "KillPd"

[Code]
procedure ShutdownPocketDeskBeforeInstall();
var
  ResultCode: Integer;
  StateDir, CmdFile: String;
  I: Integer;
begin
  // 1. Signal running GUI to gracefully tear down WireGuard & clear proxy
  StateDir := ExpandConstant('{localappdata}\PocketDesk');
  if DirExists(StateDir) then
  begin
    CmdFile := StateDir + '\wg_tray_cmd.txt';
    SaveStringToFile(CmdFile, 'quit' + #13#10, False);
  end;

  // 2. Gracefully stop WireGuard tunnel service & wait briefly for Wintun teardown
  Exec('sc.exe', 'stop PocketDeskWGTunnel', '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  for I := 1 to 10 do
  begin
    if not FileExists(StateDir + '\wg_stats.json') then
      Break;
    Sleep(150);
  end;

  // 3. Stop PocketDesk Windows service so --server is not respawned mid-upgrade
  Exec('sc.exe', 'stop PocketDesk', '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  Sleep(300);

  // 4. Clean any lingering PocketDesk / wg-socks processes (never touches unrelated apps)
  Exec('taskkill.exe', '/F /IM wg-socks.exe', '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  Exec('taskkill.exe', '/F /IM PocketDesk.exe', '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  Exec('taskkill.exe', '/F /FI "IMAGENAME eq PocketDesk-Win-x64-*.exe"', '', SW_HIDE, ewWaitUntilTerminated, ResultCode);
  Sleep(400);
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
begin
  ShutdownPocketDeskBeforeInstall();
  Result := '';
end;
