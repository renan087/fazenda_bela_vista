; Instalador do SiSFarm Scanner para Windows (Inno Setup 6). Montado pelo GitHub em .github/workflows/scanner-agent.yml:
;   iscc /DVersao=0.2.1 scanner_agent\build\windows.iss
; Instala só para o usuário (sem pedir administrador), em %LOCALAPPDATA%\Programs\SiSFarm Scanner.

#ifndef Versao
  #define Versao "0.0.0"
#endif
#define Nome "SiSFarm Scanner"
#define Exe "SiSFarm Scanner.exe"

[Setup]
AppId={{6B1F3C1E-5E7A-4E43-9B57-5F1A2C9D7A10}
AppName={#Nome}
AppVersion={#Versao}
AppVerName={#Nome} {#Versao}
AppPublisher=SiSFarm
AppPublisherURL=https://sisfarm.com.br
DefaultDirName={localappdata}\Programs\{#Nome}
DefaultGroupName={#Nome}
DisableProgramGroupPage=yes
DisableDirPage=yes
PrivilegesRequired=lowest
OutputDir=..\..\dist-scanner
OutputBaseFilename=SiSFarm-Scanner-Windows
SetupIconFile=..\..\dist-scanner\icones\icone.ico
UninstallDisplayIcon={app}\{#Exe}
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
CloseApplications=force
RestartApplications=no

[Languages]
Name: "ptbr"; MessagesFile: "compiler:Languages\BrazilianPortuguese.isl"

[Tasks]
Name: "iniciar"; Description: "Abrir o SiSFarm Scanner junto com o computador (recomendado)"; GroupDescription: "Opções:"

[Files]
Source: "..\..\dist-scanner\dist\{#Nome}\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\{#Nome}"; Filename: "{app}\{#Exe}"
Name: "{group}\Desinstalar o {#Nome}"; Filename: "{uninstallexe}"

[Registry]
; mesmo lugar que o menu do ícone liga e desliga (scanner_agent/autostart.py)
Root: HKCU; Subkey: "Software\Microsoft\Windows\CurrentVersion\Run"; ValueType: string; ValueName: "{#Nome}"; ValueData: """{app}\{#Exe}"""; Flags: uninsdeletevalue; Tasks: iniciar

[Run]
Filename: "{app}\{#Exe}"; Description: "Abrir o SiSFarm Scanner agora"; Flags: nowait postinstall

[UninstallRun]
Filename: "{sys}\taskkill.exe"; Parameters: "/F /IM ""{#Exe}"""; Flags: runhidden; RunOnceId: "FecharScanner"

[UninstallDelete]
Type: filesandordirs; Name: "{userappdata}\{#Nome}"

[Code]
// Fecha a cópia aberta antes de instalar por cima (atualização).
function PrepareToInstall(var NeedsRestart: Boolean): String;
var
  Code: Integer;
begin
  Exec(ExpandConstant('{sys}\taskkill.exe'), '/F /IM "{#Exe}"', '', SW_HIDE, ewWaitUntilTerminated, Code);
  Result := '';
end;
