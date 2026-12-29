# SHA-256 verified Windows PowerShell installer for parqscope
$ErrorActionPreference = "Stop"

$Repo = "dfbustosus/parqscope"
$Version = if ($env:PARQSCOPE_VERSION) { $env:PARQSCOPE_VERSION } else {
    (Invoke-RestMethod "https://api.github.com/repos/$Repo/releases/latest").tag_name
}
$Target = "x86_64-pc-windows-msvc"
$Archive = "parqscope-$Version-$Target.zip"
$BaseUrl = "https://github.com/$Repo/releases/download/$Version"
$InstallDir = if ($env:PARQSCOPE_INSTALL_DIR) { $env:PARQSCOPE_INSTALL_DIR } else {
    Join-Path $env:LOCALAPPDATA "parqscope\bin"
}
$Tmp = New-Item -ItemType Directory -Path (Join-Path ([System.IO.Path]::GetTempPath()) ("parqscope-" + [System.Guid]::NewGuid()))

try {
    Invoke-WebRequest -Uri "$BaseUrl/$Archive" -OutFile (Join-Path $Tmp $Archive)
    Invoke-WebRequest -Uri "$BaseUrl/SHA256SUMS" -OutFile (Join-Path $Tmp "SHA256SUMS")

    $Expected = (Get-Content (Join-Path $Tmp "SHA256SUMS") | Select-String $Archive).ToString().Split()[0].ToLower()
    $Actual = (Get-FileHash -Algorithm SHA256 (Join-Path $Tmp $Archive)).Hash.ToLower()
    if ($Expected -ne $Actual) {
        throw "SHA-256 mismatch for $Archive"
    }

    New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
    Expand-Archive -Path (Join-Path $Tmp $Archive) -DestinationPath $InstallDir -Force
    Write-Host "Installed parqscope $Version to $InstallDir\parqscope.exe"

    $PathEntries = ($env:PATH -split ';') | ForEach-Object { $_.Trim().TrimEnd('\') }
    if ($PathEntries -notcontains $InstallDir.TrimEnd('\')) {
        Write-Host ""
        Write-Host "Add to PATH (current session):"
        Write-Host "  `$env:PATH = `"$InstallDir;`$env:PATH`""
        Write-Host "Add to PATH (persistent user PATH):"
        Write-Host "  [Environment]::SetEnvironmentVariable('Path', `"$InstallDir;`$([Environment]::GetEnvironmentVariable('Path', 'User'))`", 'User')"
    }
} finally {
    Remove-Item -Recurse -Force $Tmp -ErrorAction SilentlyContinue
}
