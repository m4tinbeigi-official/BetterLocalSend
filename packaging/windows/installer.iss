[Setup]
AppName=BetterLocalSend
AppVersion=0.2.1
AppPublisher=Rick Sanchez (BetterLocalSend)
AppPublisherURL=https://m4tinbeigi-official.github.io/BetterLocalSend/
DefaultDirName={autopf}\BetterLocalSend
DefaultGroupName=BetterLocalSend
OutputDir=..\..
OutputBaseFilename=BetterLocalSend-windows-x64-setup
Compression=lzma2
SolidCompression=yes
WizardStyle=modern
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible

[Files]
Source: "..\..\app\build\windows\x64\runner\Release\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\BetterLocalSend"; Filename: "{app}\better_localsend.exe"
Name: "{autodesktop}\BetterLocalSend"; Filename: "{app}\better_localsend.exe"

[Run]
Filename: "{app}\better_localsend.exe"; Description: "Launch BetterLocalSend"; Flags: nowait postinstall skipifsilent
