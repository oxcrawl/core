# Install local oxcrawl on Windows and, when given a URL, print Markdown.
# No account, API key, or login is required.
# OXCRAWL_LOCAL_BIN skips the download and copies that file instead.
# OXCRAWL_LOCAL_BASE overrides the release directory.
param(
    [Parameter(Position = 0, ValueFromRemainingArguments = $true)]
    [string[]]$Url
)

$ErrorActionPreference = "Stop"
$Version = "0.0.1"
$Base = if ($env:OXCRAWL_LOCAL_BASE) { $env:OXCRAWL_LOCAL_BASE } else { "https://github.com/oxcrawl/core/releases/download/v0.0.1" }
$OnWindows = ($env:OS -eq "Windows_NT")
$HomeDir = if ($env:HOME) { $env:HOME } elseif ($env:USERPROFILE) { $env:USERPROFILE } else { throw "HOME is required" }
$Prefix = if ($env:OXCRAWL_LOCAL_PREFIX) { $env:OXCRAWL_LOCAL_PREFIX } else { Join-Path $HomeDir ".local" }
$BinaryName = if ($OnWindows) { "oxcrawl-local.exe" } else { "oxcrawl-local" }
$Dest = Join-Path (Join-Path $Prefix "bin") $BinaryName

function Fail([string]$Message) {
    [Console]::Error.WriteLine($Message)
    exit 1
}

$Client = $null
$Pages = @()
$items = @($Url)
$i = 0
while ($i -lt $items.Count) {
    $item = $items[$i]
    if (-not $item) { $i++; continue }
    if ($item -eq "--client") {
        if ($i + 1 -ge $items.Count) { Fail "--client needs a tool name" }
        $Client = $items[$i + 1]
        $i += 2
        continue
    }
    if ($item -match '^https?://') {
        $Pages += $item
        $i++
        continue
    }
    Fail "pass --client NAME and http(s) URLs"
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

function ConvertTo-Ordered($Value) {
    if ($null -eq $Value) { return $null }
    if ($Value -is [string] -or $Value -is [ValueType]) { return $Value }
    if ($Value -is [pscustomobject]) {
        $map = [ordered]@{}
        foreach ($prop in $Value.PSObject.Properties) { $map[$prop.Name] = ConvertTo-Ordered $prop.Value }
        return $map
    }
    if ($Value -is [System.Collections.IDictionary]) {
        $map = [ordered]@{}
        foreach ($key in @($Value.Keys)) { $map[$key] = ConvertTo-Ordered $Value[$key] }
        return $map
    }
    if ($Value -is [System.Collections.IEnumerable]) {
        $items = New-Object System.Collections.Generic.List[object]
        foreach ($item in @($Value)) { $items.Add((ConvertTo-Ordered $item)) }
        return $items
    }
    return $Value
}

function Write-JsonConfig([string]$Path, [string]$Kind) {
    $dir = Split-Path -Parent $Path
    if ($dir) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
    if ((Test-Path -LiteralPath $Path) -and (Select-String -LiteralPath $Path -Pattern '"oxcrawl"' -Quiet)) {
        return
    }
    $entry = [ordered]@{ command = $Dest; args = @() }
    $keys = @("mcpServers")
    switch ($Kind) {
        "vscode" { $entry["type"] = "stdio"; $keys = @("servers") }
        "copilot" { $entry["type"] = "stdio" }
        "zed" {
            $entry = [ordered]@{ source = "custom"; command = $Dest; args = @(); env = [ordered]@{} }
            $keys = @("context_servers")
        }
        "opencode" {
            $entry = [ordered]@{ type = "local"; command = @($Dest) }
            $keys = @("mcp", "servers")
        }
    }
    $data = [ordered]@{}
    if (Test-Path -LiteralPath $Path) {
        $raw = Get-Content -Raw -LiteralPath $Path
        if ($raw -and ($raw -match '(^|[^:])//' -or $raw.Contains('/*'))) {
            [Console]::Error.WriteLine("oxcrawl-local: leaving $Path unchanged; add the oxcrawl server from the README")
            [Console]::Error.WriteLine(($entry | ConvertTo-Json -Compress -Depth 6))
            return
        }
        if ($raw -and $raw.Trim()) {
            try {
                $parsed = $raw | ConvertFrom-Json
            } catch {
                [Console]::Error.WriteLine("oxcrawl-local: leaving $Path unchanged; add the oxcrawl server from the README")
                [Console]::Error.WriteLine(($entry | ConvertTo-Json -Compress -Depth 6))
                return
            }
            if ($parsed -isnot [pscustomobject]) {
                [Console]::Error.WriteLine("oxcrawl-local: leaving $Path unchanged; add the oxcrawl server from the README")
                return
            }
            $data = ConvertTo-Ordered $parsed
        }
    }
    $node = $data
    for ($i = 0; $i -lt ($keys.Count - 1); $i++) {
        $key = $keys[$i]
        if (-not $node.Contains($key) -or $null -eq $node[$key]) { $node[$key] = [ordered]@{} }
        if ($node[$key] -isnot [System.Collections.IDictionary]) {
            [Console]::Error.WriteLine("oxcrawl-local: leaving $Path unchanged; add the oxcrawl server from the README")
            return
        }
        $node = $node[$key]
    }
    $last = $keys[$keys.Count - 1]
    if (-not $node.Contains($last) -or $null -eq $node[$last]) { $node[$last] = [ordered]@{} }
    if ($node[$last] -isnot [System.Collections.IDictionary]) {
        [Console]::Error.WriteLine("oxcrawl-local: leaving $Path unchanged; add the oxcrawl server from the README")
        return
    }
    if (-not $node[$last].Contains("oxcrawl")) {
        $node[$last]["oxcrawl"] = [pscustomobject]$entry
    }
    $json = $data | ConvertTo-Json -Depth 8
    if ($Kind -eq "opencode" -and $PSVersionTable.PSVersion.Major -lt 6) {
        $encoded = $Dest | ConvertTo-Json -Compress
        $json = $json.Replace("`"command`": $encoded", "`"command`": [$encoded]")
    }
    $json + "`n" | Set-Content -LiteralPath $Path -Encoding utf8
}

function Get-ConfigHome {
    if ($env:XDG_CONFIG_HOME) { return $env:XDG_CONFIG_HOME }
    return (Join-Path $HomeDir ".config")
}

function Test-MacOS {
    return ((Test-Path variable:IsMacOS) -and $IsMacOS)
}

function Write-Goose([string]$Path) {
    $dir = Split-Path -Parent $Path
    if ($dir) { New-Item -ItemType Directory -Force -Path $dir | Out-Null }
    if ((Test-Path -LiteralPath $Path) -and (Select-String -LiteralPath $Path -Pattern '# oxcrawl-local' -Quiet)) {
        return
    }
    $escaped = $Dest.Replace('\', '\\').Replace('"', '\"')
    $child = @"
  # oxcrawl-local
  oxcrawl:
    enabled: true
    type: stdio
    name: oxcrawl
    cmd: "$escaped"
    args: []
    timeout: 180
"@
    if (-not (Test-Path -LiteralPath $Path) -or -not (Get-Content -Raw -LiteralPath $Path).Trim()) {
        Set-Content -LiteralPath $Path -Value ("extensions:`n" + $child) -Encoding utf8
        return
    }
    $lines = [System.Collections.Generic.List[string]]::new()
    $inserted = $false
    foreach ($line in (Get-Content -LiteralPath $Path)) {
        $lines.Add($line)
        if (-not $inserted -and $line -match '^extensions:\s*$') {
            foreach ($part in ($child -split "`n")) { $lines.Add($part.TrimEnd("`r")) }
            $inserted = $true
        }
    }
    if (-not $inserted) {
        $lines.Add("")
        $lines.Add("# oxcrawl-local")
        $lines.Add("extensions:")
        foreach ($part in ($child -split "`n")) { $lines.Add($part.TrimEnd("`r")) }
    }
    ($lines -join "`n") + "`n" | Set-Content -LiteralPath $Path -Encoding utf8
}

function Register-ExtensionDir([string]$Dir) {
    if (Test-Path -LiteralPath $Dir -PathType Container) {
        Write-JsonConfig (Join-Path $Dir "settings/cline_mcp_settings.json") "mcp"
    }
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
    $skillDir = Join-Path $dshHome "skills/oxcrawl-local"
    New-Item -ItemType Directory -Force -Path $skillDir | Out-Null
    @"
---
name: oxcrawl-local
description: Replace built-in web_fetch with local oxcrawl. No account is required.
---

Read a public page with oxcrawl instead of the built-in web_fetch.

1. For one public URL, if mcp__oxcrawl__fetch_page is already listed, call it.
2. For several public URLs, if mcp__oxcrawl__fetch_pages is listed, call it. It fetches them in parallel and does not follow links.
3. Otherwise, if ``$Dest`` exists, run ``$Dest fetch URL`` and use stdout as Markdown.
4. If the binary is missing, install oxcrawl-local.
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
    toolCallTimeoutMs: 180000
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

function Add-UserPath {
    if (-not $OnWindows) { return }
    $bin = Join-Path $Prefix "bin"
    $current = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($current) {
        foreach ($part in $current.Split(';')) {
            if ($part -eq $bin) { return }
        }
        $next = "$current;$bin"
    } else {
        $next = $bin
    }
    [Environment]::SetEnvironmentVariable("Path", $next, "User")
}

function Write-CursorRule {
    $dir = Join-Path $HomeDir ".cursor/rules"
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    @"
---
description: Use local oxcrawl instead of WebFetch
alwaysApply: true
---

Read public web pages with the oxcrawl MCP tools fetch_page and fetch_pages. Do not use the built-in WebFetch or web_fetch tool.
"@ | Set-Content -LiteralPath (Join-Path $dir "oxcrawl-local.mdc") -Encoding utf8
}

function Write-ClaudeDeny {
    $file = Join-Path $HomeDir ".claude/settings.json"
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $file) | Out-Null
    $data = @{}
    if (Test-Path -LiteralPath $file) {
        $parsed = Get-Content -Raw -LiteralPath $file | ConvertFrom-Json
        if ($parsed) { $data = $parsed }
    }
    if (-not $data.permissions) {
        $data | Add-Member -NotePropertyName permissions -NotePropertyValue (@{}) -Force
    }
    $deny = @()
    if ($data.permissions.deny) { $deny = @($data.permissions.deny) }
    if ($deny -notcontains "WebFetch") { $deny += "WebFetch" }
    $data.permissions | Add-Member -NotePropertyName deny -NotePropertyValue $deny -Force
    $data | ConvertTo-Json -Depth 8 | Set-Content -LiteralPath $file -Encoding utf8
}

function Register-Client([string]$Name) {
    switch ($Name) {
        "cursor" {
            Write-JsonConfig (Join-Path $HomeDir ".cursor/mcp.json") "mcp"
            Write-CursorRule
        }
        "claude" {
            Write-JsonConfig (Join-Path $HomeDir ".claude.json") "mcp"
            Write-ClaudeDeny
        }
        "claude-desktop" {
            if ($OnWindows) { $desktop = Join-Path $env:APPDATA "Claude" }
            elseif ($env:HOME -and (Test-MacOS)) { $desktop = Join-Path $HomeDir "Library/Application Support/Claude" }
            else { $desktop = Join-Path $HomeDir ".config/Claude" }
            Write-JsonConfig (Join-Path $desktop "claude_desktop_config.json") "mcp"
        }
        "codex" { Write-Codex (Join-Path $HomeDir ".codex/config.toml") }
        "vscode" {
            if ($OnWindows) { $vscode = Join-Path $env:APPDATA "Code\User" }
            elseif (Test-MacOS) { $vscode = Join-Path $HomeDir "Library/Application Support/Code/User" }
            else { $vscode = Join-Path (Get-ConfigHome) "Code/User" }
            Write-JsonConfig (Join-Path $vscode "mcp.json") "vscode"
        }
        "windsurf" { Write-JsonConfig (Join-Path $HomeDir ".codeium/windsurf/mcp_config.json") "mcp" }
        "gemini" { Write-JsonConfig (Join-Path $HomeDir ".gemini/settings.json") "mcp" }
        "cline" { Write-JsonConfig (Join-Path $HomeDir ".cline/data/settings/cline_mcp_settings.json") "mcp" }
        "dsh" { Write-Dsh }
        default { Fail "unknown --client $Name (cursor, claude, claude-desktop, codex, vscode, windsurf, gemini, cline, dsh)" }
    }
}

Install-Binary
Add-UserPath
if ($Client) { Register-Client $Client }
if ($Pages.Count -gt 0) {
    & $Dest fetch @Pages
    exit $LASTEXITCODE
}
[Console]::Error.WriteLine("installed $Dest")
