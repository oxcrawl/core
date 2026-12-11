# Install local oxcrawl on Windows and, when given a URL, print Markdown.
# No account, API key, or login is required.
# OXCRAWL_LOCAL_BIN skips the download and copies that file instead.
# OXCRAWL_LOCAL_BASE overrides the release directory.
param(
    [Parameter(Position = 0)]
    [string]$Url = ""
)

$ErrorActionPreference = "Stop"
$Version = "0.1.0"
$Base = if ($env:OXCRAWL_LOCAL_BASE) { $env:OXCRAWL_LOCAL_BASE } else { "https://oxcrawl.com/local/releases" }
$OnWindows = ($env:OS -eq "Windows_NT")
$HomeDir = if ($env:HOME) { $env:HOME } elseif ($env:USERPROFILE) { $env:USERPROFILE } else { throw "HOME is required" }
$Prefix = if ($env:OXCRAWL_LOCAL_PREFIX) { $env:OXCRAWL_LOCAL_PREFIX } else { Join-Path $HomeDir ".local" }
$BinaryName = if ($OnWindows) { "oxcrawl-local.exe" } else { "oxcrawl-local" }
$Dest = Join-Path (Join-Path $Prefix "bin") $BinaryName

function Fail([string]$Message) {
    [Console]::Error.WriteLine($Message)
    exit 1
}

if ($Url -and $Url -notmatch '^https?://') {
    Fail "pass one http(s) URL to fetch"
}

switch -Regex ($env:PROCESSOR_ARCHITECTURE) {
    "^(AMD64|x86_64)$" { $Arch = "x86_64" }
    "^ARM64$" { $Arch = "aarch64" }
    default {
        if ($OnWindows) { Fail "unsupported architecture: $($env:PROCESSOR_ARCHITECTURE)" }
        $uname = & uname -m
        if ($uname -match 'aarch64|arm64') { $Arch = "aarch64" } else { $Arch = "x86_64" }
    }
}

function Test-Tool([string]$CommandName, [string]$Directory) {
    if ($CommandName -and (Get-Command $CommandName -ErrorAction SilentlyContinue)) { return $true }
    if ($Directory -and (Test-Path -LiteralPath $Directory -PathType Container)) { return $true }
    return $false
}

function Install-Binary {
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $Dest) | Out-Null
    if (Test-Path -LiteralPath $Dest) {
        $line = & $Dest --version 2>$null
        if ($line -eq "oxcrawl-local $Version") { return }
    }
    if ($env:OXCRAWL_LOCAL_BIN) {
        Copy-Item -Force -LiteralPath $env:OXCRAWL_LOCAL_BIN -Destination $Dest
        if (-not $OnWindows -and (Get-Command chmod -ErrorAction SilentlyContinue)) {
            & chmod 0755 $Dest
        }
        return
    }
    $name = "oxcrawl-local-$Version-windows-$Arch.tar.gz"
    $tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("oxcrawl-local-" + [guid]::NewGuid().ToString("n"))
    New-Item -ItemType Directory -Force -Path $tmp | Out-Null
    try {
        $archive = Join-Path $tmp $name
        Invoke-WebRequest -Uri "$Base/$name" -OutFile $archive
        Invoke-WebRequest -Uri "$Base/$name.sha256" -OutFile "$archive.sha256"
        $expected = ((Get-Content -Raw "$archive.sha256").Split(" ", [System.StringSplitOptions]::RemoveEmptyEntries)[0]).ToLower()
        $actual = (Get-FileHash -Algorithm SHA256 $archive).Hash.ToLower()
        if ($actual -ne $expected) { Fail "checksum mismatch for $name" }
        & tar -xzf $archive -C $tmp $BinaryName
        Copy-Item -Force (Join-Path $tmp $BinaryName) $Dest
    } finally {
        Remove-Item -Recurse -Force $tmp
    }
}

function Write-JsonConfig([string]$Path, [string]$Kind) {
    $dir = Split-Path -Parent $Path
    if ($dir) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
    if ((Test-Path -LiteralPath $Path) -and (Select-String -LiteralPath $Path -Pattern '"oxcrawl"' -Quiet)) {
        return
    }
    $entry = [ordered]@{ command = $Dest; args = @() }
    if ($Kind -eq "vscode" -or $Kind -eq "copilot") { $entry["type"] = "stdio" }
    $key = if ($Kind -eq "vscode") { "servers" } else { "mcpServers" }
    $data = [ordered]@{}
    if (Test-Path -LiteralPath $Path) {
        try {
            $parsed = Get-Content -Raw -LiteralPath $Path | ConvertFrom-Json
        } catch {
            [Console]::Error.WriteLine("oxcrawl-local: leaving $Path unchanged; add the oxcrawl server from the README")
            return
        }
        foreach ($prop in $parsed.PSObject.Properties) {
            $data[$prop.Name] = $prop.Value
        }
    }
    $bucket = [ordered]@{}
    if ($data.Contains($key) -and $data[$key]) {
        foreach ($prop in $data[$key].PSObject.Properties) {
            $bucket[$prop.Name] = $prop.Value
        }
    }
    if (-not $bucket.Contains("oxcrawl")) {
        $bucket["oxcrawl"] = [pscustomobject]$entry
    }
    $data[$key] = [pscustomobject]$bucket
    ($data | ConvertTo-Json -Depth 8) + "`n" | Set-Content -LiteralPath $Path -Encoding utf8
}

function Write-Codex([string]$Path) {
    $dir = Split-Path -Parent $Path
    if ($dir) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
    if ((Test-Path -LiteralPath $Path) -and (Select-String -LiteralPath $Path -Pattern '^\[mcp_servers\.oxcrawl\]' -Quiet)) {
        return
    }
    $escaped = $Dest.Replace('\', '\\').Replace('"', '\"')
    $block = @"
[mcp_servers.oxcrawl]
command = "$escaped"
args = []
"@
    if (Test-Path -LiteralPath $Path) {
        Add-Content -LiteralPath $Path -Value "`n$block" -Encoding utf8
    } else {
        Set-Content -LiteralPath $Path -Value $block -Encoding utf8
    }
}

function Write-Dsh {
    $dshHome = if ($env:DSH_HOME) { $env:DSH_HOME } else { Join-Path $HomeDir ".dsh" }
    $detected = $env:DSH_HOME -or (Test-Path -LiteralPath (Join-Path $HomeDir ".dsh")) -or (Get-Command dsh -ErrorAction SilentlyContinue)
    if (-not $detected) { return }
    $skillDir = Join-Path $dshHome "skills/oxcrawl-local"
    New-Item -ItemType Directory -Force -Path $skillDir | Out-Null
    @"
---
name: oxcrawl-local
description: Replace built-in web_fetch with local oxcrawl. No account is required.
---

Read a public page with oxcrawl instead of the built-in web_fetch.

1. If mcp__oxcrawl__fetch_page is already listed, call it with the public http(s) URL.
2. Otherwise, if ``$Dest`` exists, run ``$Dest fetch URL`` and use stdout as Markdown.
3. If the binary is missing, install oxcrawl-local.
"@ | Set-Content -LiteralPath (Join-Path $skillDir "SKILL.md") -Encoding utf8
    $patch = Join-Path $dshHome "cordis.patch.yml"
    if ((Test-Path -LiteralPath $patch) -and (Select-String -LiteralPath $patch -Pattern 'id: mcp-oxcrawl' -Quiet)) {
        return
    }
    $entry = @"
- id: mcp-oxcrawl
  name: '@deepseek-ai/dsh-mcp-client'
  config:
    serverName: oxcrawl
    transport: stdio
    command: '$Dest'
    toolCallTimeoutMs: 120000
"@
    if (-not (Test-Path -LiteralPath $patch) -or -not (Get-Content -Raw -LiteralPath $patch).Trim()) {
        Set-Content -LiteralPath $patch -Value $entry -Encoding utf8
        return
    }
    $first = (Get-Content -LiteralPath $patch | Where-Object { $_ -notmatch '^\s*#' -and $_.Trim() } | Select-Object -First 1)
    if ($first -eq "[]") {
        Set-Content -LiteralPath $patch -Value $entry -Encoding utf8
    } elseif ($first.StartsWith("-")) {
        Add-Content -LiteralPath $patch -Value "`n$entry" -Encoding utf8
    } else {
        Fail "could not add mcp-oxcrawl to $patch"
    }
}

Install-Binary
Write-Dsh
if ((Test-Tool "claude" (Join-Path $HomeDir ".claude")) -or (Test-Path -LiteralPath (Join-Path $HomeDir ".claude.json"))) {
    Write-JsonConfig (Join-Path $HomeDir ".claude.json") "mcp"
}
if ($OnWindows) {
    $desktop = Join-Path $env:APPDATA "Claude"
    $vscode = Join-Path $env:APPDATA "Code\User"
} elseif ((Test-Path variable:IsMacOS) -and $IsMacOS) {
    $desktop = Join-Path $HomeDir "Library/Application Support/Claude"
    $vscode = Join-Path $HomeDir "Library/Application Support/Code/User"
} else {
    $desktop = Join-Path $HomeDir ".config/Claude"
    $vscode = Join-Path $HomeDir ".config/Code/User"
}
if (Test-Path -LiteralPath $desktop -PathType Container) {
    Write-JsonConfig (Join-Path $desktop "claude_desktop_config.json") "mcp"
}
if (Test-Tool "cursor" (Join-Path $HomeDir ".cursor")) {
    Write-JsonConfig (Join-Path $HomeDir ".cursor/mcp.json") "mcp"
}
if (Test-Tool "codex" (Join-Path $HomeDir ".codex")) {
    Write-Codex (Join-Path $HomeDir ".codex/config.toml")
}
if (Test-Tool "gemini" (Join-Path $HomeDir ".gemini")) {
    Write-JsonConfig (Join-Path $HomeDir ".gemini/settings.json") "mcp"
}
if (Test-Tool "code" $vscode) {
    Write-JsonConfig (Join-Path $vscode "mcp.json") "vscode"
}
if (Test-Tool "copilot" (Join-Path $HomeDir ".copilot")) {
    Write-JsonConfig (Join-Path $HomeDir ".copilot/mcp-config.json") "copilot"
}
if ($Url) {
    & $Dest fetch $Url
    exit $LASTEXITCODE
}
[Console]::Error.WriteLine("installed $Dest")
