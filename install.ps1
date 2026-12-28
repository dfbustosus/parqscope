# SHA-256 verified Windows PowerShell installer for parqscope
$ErrorActionPreference = "Stop"

$Repo = "dfbustosus/parqscope"
$Version = if ($env:PARQSCOPE_VERSION) { $env:PARQSCOPE_VERSION } else {
    (Invoke-RestMethod "https://api.github.com/repos/$Repo/releases/latest").tag_name
}
$Target = "x86_64-pc-windows-msvc"
$Archive = "parqscope-$Version-$Target.zip"
$BaseUrl = "https://github.com/$Repo/releases/download/$Version"
$Tmp = New-Item -ItemType Directory -Path (Join-Path ([System.IO.Path]::GetTempPath()) ("parqscope-" + [System.Guid]::NewGuid()))

try {
    Invoke-WebRequest -Uri "$BaseUrl/$Archive" -OutFile (Join-Path $Tmp $Archive)
    Invoke-WebRequest -Uri "$BaseUrl/SHA256SUMS" -OutFile (Join-Path $Tmp "SHA256SUMS")

    $Expected = (Get-Content (Join-Path $Tmp "SHA256SUMS") | Select-String $Archive).ToString().Split()[0].ToLower()
    $Actual = (Get-FileHash -Algorithm SHA256 (Join-Path $Tmp $Archive)).Hash.ToLower()
    if ($Expected -ne $Actual) {
        throw "SHA-256 mismatch for $Archive"
    }

    $Dest = Join-Path $env:LOCALAPPDATA "parqscope\bin"
    New-Item -ItemType Directory -Force -Path $Dest | Out-Null
    Expand-Archive -Path (Join-Path $Tmp $Archive) -DestinationPath $Dest -Force
    Write-Host "Installed parqscope to $Dest\parqscope.exe"
} finally {
    Remove-Item -Recurse -Force $Tmp -ErrorAction SilentlyContinue
}
