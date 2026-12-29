#!/bin/sh
# Exercise the local installer without downloading a release.
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
unset XDG_CONFIG_HOME

stub="$work/stub"
cat > "$stub" <<'EOF'
#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "oxcrawl-local 0.0.1"
    exit 0
fi
if [ "$1" = "fetch" ]; then
    shift
    printf 'markdown:%s\n' "$*"
    exit 0
fi
echo "unexpected: $*" >&2
exit 1
EOF
chmod 0755 "$stub"

home="$work/home"
mkdir -p "$home"
out=$(
    HOME="$home" \
        OXCRAWL_LOCAL_BIN="$stub" \
        OXCRAWL_LOCAL_PREFIX="$home/.local" \
        DSH_HOME="$home/.dsh" \
        sh "$root/scripts/install-local.sh" "https://example.com/page"
)
printf '%s\n' "$out" | grep -qx 'markdown:https://example.com/page'
test -x "$home/.local/bin/oxcrawl-local"
test -f "$home/.dsh/skills/oxcrawl-local/SKILL.md"
grep -q 'oxcrawl-local' "$home/.dsh/skills/oxcrawl-local/SKILL.md"
grep -q 'web_fetch' "$home/.dsh/skills/oxcrawl-local/SKILL.md"
grep -q 'fetch_pages' "$home/.dsh/skills/oxcrawl-local/SKILL.md"
grep -q 'id: mcp-oxcrawl' "$home/.dsh/cordis.patch.yml"
grep -q '180000' "$home/.dsh/cordis.patch.yml"
grep -q "command: '$home/.local/bin/oxcrawl-local'" "$home/.dsh/cordis.patch.yml"

# A second run keeps one MCP entry and does not download.
HOME="$home" \
    OXCRAWL_LOCAL_PREFIX="$home/.local" \
    DSH_HOME="$home/.dsh" \
    OXCRAWL_LOCAL_BASE="http://127.0.0.1:9/missing" \
    sh "$root/scripts/install-local.sh" >/dev/null
test "$(grep -c 'id: mcp-oxcrawl' "$home/.dsh/cordis.patch.yml")" = "1"

# An existing profile patch is preserved.
printf '%s\n' '- id: keep-me' > "$home/.dsh/cordis.patch.yml"
rm -f "$home/.local/bin/oxcrawl-local"
HOME="$home" \
    OXCRAWL_LOCAL_BIN="$stub" \
    OXCRAWL_LOCAL_PREFIX="$home/.local" \
    DSH_HOME="$home/.dsh" \
    sh "$root/scripts/install-local.sh" >/dev/null
grep -q 'id: keep-me' "$home/.dsh/cordis.patch.yml"
test "$(grep -c 'id: mcp-oxcrawl' "$home/.dsh/cordis.patch.yml")" = "1"

if HOME="$home" \
    OXCRAWL_LOCAL_PREFIX="$home/.local" \
    DSH_HOME="$home/.dsh" \
    sh "$root/scripts/install-local.sh" 'ftp://example.com' \
    >/dev/null 2>&1; then
    echo "non-http URL was accepted" >&2
    exit 1
fi

many=$(
    HOME="$home" \
        OXCRAWL_LOCAL_BIN="$stub" \
        OXCRAWL_LOCAL_PREFIX="$home/.local" \
        DSH_HOME="$home/.dsh" \
        sh "$root/scripts/install-local.sh" "https://example.com/a" "https://example.com/b"
)
printf '%s\n' "$many" | grep -qx 'markdown:https://example.com/a https://example.com/b'

if [ "$(uname -s)" = "Linux" ]; then
    printf '2\n' > "$work/uring-disabled"
    uring_err="$work/uring-err"
    HOME="$home" \
        OXCRAWL_LOCAL_BIN="$stub" \
        OXCRAWL_LOCAL_PREFIX="$home/.local" \
        DSH_HOME="$home/.dsh" \
        OXCRAWL_IO_URING_DISABLED_FILE="$work/uring-disabled" \
        sh "$root/scripts/install-local.sh" >/dev/null 2>"$uring_err"
    grep -q 'polling' "$uring_err"
    test -x "$home/.local/bin/oxcrawl-local"
fi

# Register every detected client, and leave undetected clients untouched.
clients="$work/clients"
mkdir -p "$clients/.cursor" "$clients/.claude" "$clients/.codex" "$clients/.gemini" \
    "$clients/.config/Claude" "$clients/.config/Code/User" "$clients/.copilot" \
    "$clients/.dsh" \
    "$clients/.codeium/windsurf" \
    "$clients/.config/devin" \
    "$clients/.cline" \
    "$clients/.config/Code/User/globalStorage/saoudrizwan.claude-dev" \
    "$clients/.config/Code/User/globalStorage/rooveterinaryinc.roo-cline" \
    "$clients/.config/Code - Insiders/User/globalStorage/saoudrizwan.claude-dev" \
    "$clients/.continue" \
    "$clients/.config/zed" \
    "$clients/.junie" \
    "$clients/.kiro" \
    "$clients/.qwen" \
    "$clients/.config/opencode" \
    "$clients/.config/goose" \
    "$clients/.aws/amazonq" \
    "$clients/.trae"
printf '%s\n' '{"mcpServers":{"other":{"command":"keep"}}}' > "$clients/.cursor/mcp.json"
printf '%s\n' '{"theme":"one"}' > "$clients/.config/zed/settings.json"
printf '%s\n' '{"mcp":{"servers":{"other":{"type":"local","command":["keep"]}}}}' > "$clients/.config/opencode/opencode.json"
cat > "$clients/.config/goose/config.yaml" <<'EOF'
extensions:
  other:
    type: stdio
    cmd: keep
EOF
bindir="$work/path"
mkdir -p "$bindir"
for cmd in uname mkdir cp chmod grep sed cat mktemp python3 dirname install sha256sum tar rm tail mv tr; do
    command -v "$cmd" >/dev/null 2>&1 || continue
    ln -s "$(command -v "$cmd")" "$bindir/$cmd"
done
PATH="$bindir" \
    HOME="$clients" \
    OXCRAWL_LOCAL_BIN="$stub" \
    OXCRAWL_LOCAL_PREFIX="$clients/.local" \
    DSH_HOME="$clients/.dsh" \
    /bin/sh "$root/scripts/install-local.sh" >/dev/null
test -f "$clients/.claude.json"
grep -q '"oxcrawl"' "$clients/.claude.json"
grep -q '"other"' "$clients/.cursor/mcp.json"
grep -q '"oxcrawl"' "$clients/.cursor/mcp.json"
grep -q '\[mcp_servers\.oxcrawl\]' "$clients/.codex/config.toml"
grep -q '"oxcrawl"' "$clients/.gemini/settings.json"
grep -q '"oxcrawl"' "$clients/.config/Claude/claude_desktop_config.json"
grep -q '"servers"' "$clients/.config/Code/User/mcp.json"
grep -q '"type": "stdio"' "$clients/.copilot/mcp-config.json"
test "$(grep -c 'id: mcp-oxcrawl' "$clients/.dsh/cordis.patch.yml")" = "1"
grep -q '"oxcrawl"' "$clients/.codeium/windsurf/mcp_config.json"
grep -q '"oxcrawl"' "$clients/.config/devin/mcp_config.json"
grep -q '"oxcrawl"' "$clients/.cline/data/settings/cline_mcp_settings.json"
grep -q "$clients/.local/bin/oxcrawl-local" "$clients/.config/Code/User/globalStorage/saoudrizwan.claude-dev/settings/cline_mcp_settings.json"
grep -q '"oxcrawl"' "$clients/.config/Code/User/globalStorage/rooveterinaryinc.roo-cline/settings/cline_mcp_settings.json"
grep -q '"servers"' "$clients/.config/Code - Insiders/User/mcp.json"
grep -q '"oxcrawl"' "$clients/.config/Code - Insiders/User/globalStorage/saoudrizwan.claude-dev/settings/cline_mcp_settings.json"
grep -q '"oxcrawl"' "$clients/.continue/mcpServers/oxcrawl.json"
grep -q '"context_servers"' "$clients/.config/zed/settings.json"
grep -q '"source": "custom"' "$clients/.config/zed/settings.json"
grep -q '"theme": "one"' "$clients/.config/zed/settings.json"
grep -q '"oxcrawl"' "$clients/.junie/mcp/mcp.json"
grep -q '"oxcrawl"' "$clients/.kiro/settings/mcp.json"
grep -q '"oxcrawl"' "$clients/.qwen/settings.json"
grep -q '"type": "local"' "$clients/.config/opencode/opencode.json"
grep -q '"other"' "$clients/.config/opencode/opencode.json"
grep -q '# oxcrawl-local' "$clients/.config/goose/config.yaml"
grep -q 'cmd: keep' "$clients/.config/goose/config.yaml"
grep -q "cmd: \"$clients/.local/bin/oxcrawl-local\"" "$clients/.config/goose/config.yaml"
grep -q 'timeout: 180' "$clients/.config/goose/config.yaml"
grep -q '"oxcrawl"' "$clients/.aws/amazonq/mcp.json"
grep -q '"oxcrawl"' "$clients/.config/Trae/User/mcp.json"
grep -q '"command"' "$clients/.config/Trae/User/mcp.json"
if grep -q '"type"' "$clients/.config/Trae/User/mcp.json"; then
    echo "Trae config includes a type field" >&2
    exit 1
fi
# A second run does not duplicate the Cursor server.
PATH="$bindir" \
    HOME="$clients" \
    OXCRAWL_LOCAL_PREFIX="$clients/.local" \
    DSH_HOME="$clients/.dsh" \
    /bin/sh "$root/scripts/install-local.sh" >/dev/null
test "$(grep -c '"oxcrawl"' "$clients/.cursor/mcp.json")" = "1"
test "$(grep -c '# oxcrawl-local' "$clients/.config/goose/config.yaml")" = "1"
test "$(grep -c '"oxcrawl"' "$clients/.codeium/windsurf/mcp_config.json")" = "1"

absent="$work/absent"
mkdir -p "$absent"
PATH="$bindir" \
    HOME="$absent" \
    OXCRAWL_LOCAL_BIN="$stub" \
    OXCRAWL_LOCAL_PREFIX="$absent/.local" \
    DSH_HOME="" \
    /bin/sh "$root/scripts/install-local.sh" >/dev/null
test ! -e "$absent/.dsh/cordis.patch.yml"
test ! -e "$absent/.claude.json"
test ! -e "$absent/.cursor/mcp.json"
test ! -e "$absent/.codeium/windsurf/mcp_config.json"
test ! -e "$absent/.continue/mcpServers/oxcrawl.json"
test ! -e "$absent/.config/goose/config.yaml"
test ! -e "$absent/.config/Trae/User/mcp.json"
test ! -e "$absent/.config/zed/settings.json"
test -x "$absent/.local/bin/oxcrawl-local"

# A commented Zed settings file is left untouched.
jsonc="$work/jsonc"
mkdir -p "$jsonc/.config/zed"
printf '%s\n' '{ // keep' '  "theme": "one"' '}' > "$jsonc/.config/zed/settings.json"
PATH="$bindir" \
    HOME="$jsonc" \
    OXCRAWL_LOCAL_BIN="$stub" \
    OXCRAWL_LOCAL_PREFIX="$jsonc/.local" \
    DSH_HOME="" \
    /bin/sh "$root/scripts/install-local.sh" >/dev/null
grep -q '// keep' "$jsonc/.config/zed/settings.json"
if grep -q 'context_servers' "$jsonc/.config/zed/settings.json"; then
    echo "commented Zed settings were rewritten" >&2
    exit 1
fi

grep -q 'oxcrawl-local.exe' "$root/scripts/install-local.ps1"
grep -q 'mcpServers' "$root/scripts/install-local.ps1"
grep -q 'fetch_pages' "$root/scripts/install-local.ps1"
grep -q '180000' "$root/scripts/install-local.ps1"
grep -q 'context_servers' "$root/scripts/install-local.ps1"
grep -q 'saoudrizwan.claude-dev' "$root/scripts/install-local.ps1"
grep -q 'Code - Insiders' "$root/scripts/install-local.sh"
grep -q 'Library/Application Support/Trae/User' "$root/scripts/install-local.sh"
grep -q 'oxcrawl-local.exe' "$root/scripts/package-oxcrawl-local.sh"
grep -q 'aarch64-pc-windows-msvc' "$root/scripts/package-oxcrawl-local.sh"
grep -q 'windows-11-arm' "$root/.github/workflows/release-oxcrawl-local.yml"
grep -q 'ghcr.io/oxcrawl/oxcrawl-local' "$root/.github/workflows/release-oxcrawl-local.yml"
grep -q 'runs-on: ubuntu-26.04' "$root/.github/workflows/release-oxcrawl-local.yml"
grep -q 'docker pull --platform linux/amd64' "$root/.github/workflows/release-oxcrawl-local.yml"
grep -q 'package-oxcrawl-local.sh' "$root/.github/workflows/release-oxcrawl-local.yml"

if ! command -v pwsh >/dev/null 2>&1; then
    echo "pwsh is required to test install-local.ps1" >&2
    exit 1
fi
pwsh -NoProfile -File "$root/scripts/test-install-local.ps1"

echo "install-local ok"
