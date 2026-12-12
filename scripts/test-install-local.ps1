# Exercise install-local.ps1 against a fake home. No release is downloaded.
$ErrorActionPreference = "Stop"
$root = Resolve-Path (Join-Path $PSScriptRoot "..")
$installer = Join-Path $root "scripts/install-local.ps1"
$work = Join-Path ([System.IO.Path]::GetTempPath()) ("oxcrawl-install-" + [guid]::NewGuid().ToString("n"))
New-Item -ItemType Directory -Force -Path $work | Out-Null

function New-Stub([string]$Path) {
    @'
#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "oxcrawl-local 0.0.1"
    exit 0
fi
exit 0
'@ | Set-Content -LiteralPath $Path -Encoding ascii
    & chmod 0755 $Path
}

function Invoke-Installer {
    & $installer
    if (-not $?) { throw "install-local.ps1 failed" }
}

function Assert-Match([string]$Path, [string]$Pattern) {
    if (-not (Select-String -LiteralPath $Path -Pattern $Pattern -Quiet)) {
        throw "missing $Pattern in $Path"
    }
}

try {
    $stub = Join-Path $work "stub"
    New-Stub $stub

    $linux = Join-Path $work "linux"
    New-Item -ItemType Directory -Force -Path @(
        (Join-Path $linux ".cursor"),
        (Join-Path $linux ".config/zed"),
        (Join-Path $linux ".config/opencode"),
        (Join-Path $linux ".config/goose"),
        (Join-Path $linux ".codeium/windsurf"),
        (Join-Path $linux ".continue"),
        (Join-Path $linux ".trae")
    ) | Out-Null
    Set-Content -LiteralPath (Join-Path $linux ".config/zed/settings.json") -Value '{"theme":"one"}' -Encoding ascii
    Set-Content -LiteralPath (Join-Path $linux ".config/opencode/opencode.json") -Value '{"mcp":{"servers":{"other":{"type":"local","command":["keep"]}}}}' -Encoding ascii
    Set-Content -LiteralPath (Join-Path $linux ".config/goose/config.yaml") -Value "extensions:`n  other:`n    cmd: keep`n" -Encoding ascii

    $env:OS = "Linux"
    $env:HOME = $linux
    $env:USERPROFILE = $linux
    $env:XDG_CONFIG_HOME = Join-Path $linux ".config"
    $env:OXCRAWL_LOCAL_BIN = $stub
    $env:OXCRAWL_LOCAL_PREFIX = Join-Path $linux ".local"
    $env:DSH_HOME = ""
    $env:PROCESSOR_ARCHITECTURE = "AMD64"
    Invoke-Installer
    $linuxBin = Join-Path $linux ".local/bin/oxcrawl-local"
    Assert-Match (Join-Path $linux ".config/zed/settings.json") "context_servers"
    Assert-Match (Join-Path $linux ".config/zed/settings.json") '"theme": "one"'
    Assert-Match (Join-Path $linux ".config/opencode/opencode.json") '"type": "local"'
    Assert-Match (Join-Path $linux ".config/opencode/opencode.json") '"other"'
    Assert-Match (Join-Path $linux ".codeium/windsurf/mcp_config.json") $linuxBin
    Assert-Match (Join-Path $linux ".continue/mcpServers/oxcrawl.json") "mcpServers"
    Assert-Match (Join-Path $linux ".config/goose/config.yaml") "# oxcrawl-local"
    Assert-Match (Join-Path $linux ".config/goose/config.yaml") "cmd: keep"
    Assert-Match (Join-Path $linux ".config/Trae/User/mcp.json") "mcpServers"
    $open = Get-Content -Raw -LiteralPath (Join-Path $linux ".config/opencode/opencode.json") | ConvertFrom-Json
    $command = @($open.mcp.servers.oxcrawl.command)
    if ($command.Count -ne 1 -or $command[0] -ne $linuxBin) {
        throw "OpenCode command was not a one-element array"
    }
    Invoke-Installer
    $gooseHits = @(Select-String -LiteralPath (Join-Path $linux ".config/goose/config.yaml") -Pattern "# oxcrawl-local" -AllMatches)
    if ($gooseHits.Count -ne 1) { throw "goose entry was duplicated" }

    $windows = Join-Path $work "windows"
    $appData = Join-Path $windows "AppData/Roaming"
    New-Item -ItemType Directory -Force -Path @(
        (Join-Path $appData "Zed"),
        (Join-Path $appData "devin"),
        (Join-Path $appData "Code/User/globalStorage/saoudrizwan.claude-dev"),
        (Join-Path $appData "Code/User/globalStorage/rooveterinaryinc.roo-cline"),
        (Join-Path $appData "Code - Insiders/User"),
        (Join-Path $appData "Block/goose"),
        (Join-Path $windows ".trae"),
        (Join-Path $windows ".codeium/windsurf")
    ) | Out-Null
    Set-Content -LiteralPath (Join-Path $appData "Block/goose/config.yaml") -Value "extensions:`n  other:`n    cmd: keep`n" -Encoding ascii
    $env:OS = "Windows_NT"
    $env:HOME = $windows
    $env:USERPROFILE = $windows
    $env:APPDATA = $appData
    $env:XDG_CONFIG_HOME = Join-Path $windows ".config"
    $env:OXCRAWL_LOCAL_PREFIX = Join-Path $windows ".local"
    $env:PROCESSOR_ARCHITECTURE = "AMD64"
    Invoke-Installer
    $windowsBin = Join-Path $windows ".local/bin/oxcrawl-local.exe"
    if (-not (Test-Path -LiteralPath $windowsBin)) { throw "missing $windowsBin" }
    Assert-Match (Join-Path $appData "Zed/settings.json") "context_servers"
    Assert-Match (Join-Path $appData "devin/mcp_config.json") "mcpServers"
    Assert-Match (Join-Path $appData "Trae/User/mcp.json") ([regex]::Escape($windowsBin))
    Assert-Match (Join-Path $appData "Code - Insiders/User/mcp.json") '"servers"'
    Assert-Match (Join-Path $appData "Code/User/globalStorage/saoudrizwan.claude-dev/settings/cline_mcp_settings.json") "mcpServers"
    Assert-Match (Join-Path $appData "Code/User/globalStorage/rooveterinaryinc.roo-cline/settings/cline_mcp_settings.json") "mcpServers"
    Assert-Match (Join-Path $appData "Block/goose/config.yaml") "# oxcrawl-local"
    Assert-Match (Join-Path $windows ".codeium/windsurf/mcp_config.json") "mcpServers"
    if (Test-Path -LiteralPath (Join-Path $windows ".config/zed/settings.json")) {
        throw "Windows registration wrote the Linux Zed path"
    }

    $commented = Join-Path $work "commented"
    $commentedApp = Join-Path $commented "AppData/Roaming"
    New-Item -ItemType Directory -Force -Path (Join-Path $commentedApp "Zed") | Out-Null
    Set-Content -LiteralPath (Join-Path $commentedApp "Zed/settings.json") -Value "{ // keep`n  `"theme`": `"one`"`n}`n" -Encoding ascii
    $env:HOME = $commented
    $env:USERPROFILE = $commented
    $env:APPDATA = $commentedApp
    $env:OXCRAWL_LOCAL_PREFIX = Join-Path $commented ".local"
    Invoke-Installer
    $zedText = Get-Content -Raw -LiteralPath (Join-Path $commentedApp "Zed/settings.json")
    if ($zedText -notmatch "// keep" -or $zedText -match "context_servers") {
        throw "commented Zed settings were rewritten"
    }
} finally {
    Remove-Item -Recurse -Force $work
}

Write-Output "install-local.ps1 ok"
