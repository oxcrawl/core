#!/bin/sh
# Exercise the local installer without downloading a release.
set -eu

root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

stub="$work/stub"
cat > "$stub" <<'EOF'
#!/bin/sh
if [ "$1" = "--version" ]; then
    echo "oxcrawl-local 0.1.0"
    exit 0
fi
if [ "$1" = "fetch" ]; then
    printf 'markdown:%s\n' "$2"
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
grep -q 'id: mcp-oxcrawl' "$home/.dsh/cordis.patch.yml"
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

# Register every detected client, and leave undetected clients untouched.
clients="$work/clients"
mkdir -p "$clients/.cursor" "$clients/.claude" "$clients/.codex" "$clients/.gemini" \
    "$clients/.config/Claude" "$clients/.config/Code/User" "$clients/.copilot" \
    "$clients/.dsh"
printf '%s\n' '{"mcpServers":{"other":{"command":"keep"}}}' > "$clients/.cursor/mcp.json"
bindir="$work/path"
mkdir -p "$bindir"
for cmd in uname mkdir cp chmod grep sed cat mktemp python3 dirname install sha256sum tar rm tail; do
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
# A second run does not duplicate the Cursor server.
PATH="$bindir" \
    HOME="$clients" \
    OXCRAWL_LOCAL_PREFIX="$clients/.local" \
    DSH_HOME="$clients/.dsh" \
    /bin/sh "$root/scripts/install-local.sh" >/dev/null
test "$(grep -c '"oxcrawl"' "$clients/.cursor/mcp.json")" = "1"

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
test -x "$absent/.local/bin/oxcrawl-local"
grep -q 'oxcrawl-local.exe' "$root/scripts/install-local.ps1"
grep -q 'mcpServers' "$root/scripts/install-local.ps1"
grep -q 'fetch' "$root/scripts/install-local.ps1"

echo "install-local ok"
