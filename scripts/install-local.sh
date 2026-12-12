#!/bin/sh
# Install local oxcrawl and, when given a URL, print that page as Markdown.
# Served at https://oxcrawl.com/local/install. This package is separate from
# the regional oxcrawl-worker build. Linux and macOS use this script.
# Windows uses scripts/install-local.ps1.
#
#   curl -fsSL https://oxcrawl.com/local/install | sh -s -- https://example.com
#
# OXCRAWL_LOCAL_BIN skips the download and copies that file instead.
# OXCRAWL_LOCAL_BASE overrides the release directory.
# No account, API key, or login is required.
set -eu

VERSION=0.1.0
BASE="${OXCRAWL_LOCAL_BASE:-https://oxcrawl.com/local/releases}"
PREFIX="${OXCRAWL_LOCAL_PREFIX:-${HOME:?HOME is required}/.local}"

die() {
    printf '%s\n' "$1" >&2
    exit 1
}

os_slug() {
    case "$(uname -s)" in
        Linux) printf '%s\n' linux ;;
        Darwin) printf '%s\n' darwin ;;
        MINGW* | MSYS* | CYGWIN*)
            die "On Windows, run install-local.ps1"
            ;;
        *) die "unsupported operating system: $(uname -s)" ;;
    esac
}

arch_slug() {
    case "$(uname -m)" in
        x86_64 | amd64) printf '%s\n' x86_64 ;;
        aarch64 | arm64) printf '%s\n' aarch64 ;;
        *) die "unsupported architecture: $(uname -m)" ;;
    esac
}

OS_SLUG=$(os_slug)
ARCH_SLUG=$(arch_slug)

if [ "$OS_SLUG" = "linux" ]; then
    uring_disabled="${OXCRAWL_IO_URING_DISABLED_FILE:-/proc/sys/kernel/io_uring_disabled}"
    if [ -r "$uring_disabled" ] && [ "$(cat "$uring_disabled")" = "2" ]; then
        printf '%s\n' "io_uring is disabled on this kernel; oxcrawl-local will use the polling driver" >&2
    fi
fi

for url in "$@"; do
    case "$url" in
        http://* | https://*) ;;
        *) die "pass http(s) URLs to fetch" ;;
    esac
done

dest="$PREFIX/bin/oxcrawl-local"
case "$dest" in
    *"'"*) die "install path cannot contain a single quote" ;;
esac

json_escape() {
    printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

toml_escape() {
    json_escape "$1"
}

tool_present() {
    command_name=$1
    directory=$2
    if [ -n "$command_name" ] && command -v "$command_name" >/dev/null 2>&1; then
        return 0
    fi
    if [ -n "$directory" ] && [ -d "$directory" ]; then
        return 0
    fi
    return 1
}

install_binary() {
    mkdir -p "$PREFIX/bin"
    if [ -x "$dest" ] && "$dest" --version 2>/dev/null | grep -qx "oxcrawl-local $VERSION"; then
        return 0
    fi
    if [ -n "${OXCRAWL_LOCAL_BIN:-}" ]; then
        cp "$OXCRAWL_LOCAL_BIN" "$dest"
        chmod 0755 "$dest"
        return 0
    fi
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    name="oxcrawl-local-${VERSION}-${OS_SLUG}-${ARCH_SLUG}.tar.gz"
    curl -fsSL "$BASE/$name" -o "$tmp/$name"
    curl -fsSL "$BASE/$name.sha256" -o "$tmp/$name.sha256"
    (
        cd "$tmp"
        if command -v sha256sum >/dev/null 2>&1; then
            sha256sum -c "$name.sha256"
        else
            shasum -a 256 -c "$name.sha256"
        fi
    )
    tar -xzf "$tmp/$name" -C "$tmp" oxcrawl-local
    install -m 0755 "$tmp/oxcrawl-local" "$dest"
    rm -rf "$tmp"
    trap - EXIT
}

write_skill() {
    skill_dir="$DSH_HOME/skills/oxcrawl-local"
    mkdir -p "$skill_dir"
    cat > "$skill_dir/SKILL.md" <<EOF
---
name: oxcrawl-local
description: Replace built-in web_fetch with local oxcrawl. 读公开网页时用本机 oxcrawl 拿 Markdown，替代 dsh 自带的 web_fetch。不需要 oxcrawl 账号。
---

读公开网页时用 oxcrawl，不要用内置 web_fetch。

1. 一个公开 URL：若工具列表里已有 \`mcp__oxcrawl__fetch_page\`，调用它。
2. 多个公开 URL：若有 \`mcp__oxcrawl__fetch_pages\`，用它并行抓取，不跟随链接。
3. 否则若 \`$dest\` 存在，运行 \`$dest fetch URL\`，把标准输出当作 Markdown。
4. 若二进制不存在，运行 \`curl -fsSL https://oxcrawl.com/local/install | sh -s -- URL\`。
EOF
}

write_patch() {
    mkdir -p "$DSH_HOME"
    patch="$DSH_HOME/cordis.patch.yml"
    if [ -f "$patch" ] && grep -q 'id: mcp-oxcrawl' "$patch"; then
        return 0
    fi
    entry="- id: mcp-oxcrawl
  name: '@deepseek-ai/dsh-mcp-client'
  config:
    serverName: oxcrawl
    transport: stdio
    command: '$dest'
    toolCallTimeoutMs: 180000"
    if [ ! -s "$patch" ]; then
        printf '%s\n' "$entry" > "$patch"
        return 0
    fi
    first=$(sed -n '/^[[:space:]]*#/d;/^[[:space:]]*$/d;p;q' "$patch")
    case "$first" in
        "[]")
            printf '%s\n' "$entry" > "$patch"
            ;;
        -*)
            if [ -n "$(tail -c 1 "$patch")" ]; then
                printf '\n' >> "$patch"
            fi
            printf '\n%s\n' "$entry" >> "$patch"
            ;;
        *)
            die "could not add mcp-oxcrawl to $patch"
            ;;
    esac
}

write_json_config() {
    file=$1
    kind=$2
    mkdir -p "$(dirname "$file")"
    if [ -f "$file" ] && grep -q '"oxcrawl"' "$file"; then
        return 0
    fi
    if command -v python3 >/dev/null 2>&1; then
        if python3 - "$file" "$dest" "$kind" <<'PY'
import json
import re
import sys

path, command, kind = sys.argv[1:]

def entry_for(kind, command):
    if kind == "zed":
        return {"source": "custom", "command": command, "args": [], "env": {}}
    if kind == "opencode":
        return {"type": "local", "command": [command]}
    entry = {"command": command, "args": []}
    if kind in ("vscode", "copilot"):
        entry["type"] = "stdio"
    return entry

def keys_for(kind):
    if kind == "vscode":
        return ["servers"]
    if kind == "zed":
        return ["context_servers"]
    if kind == "opencode":
        return ["mcp", "servers"]
    return ["mcpServers"]

entry = entry_for(kind, command)
keys = keys_for(kind)
data = {}
try:
    with open(path, encoding="utf-8") as handle:
        raw = handle.read().strip()
    if raw and (re.search(r"(^|[^:])//", raw) or "/*" in raw):
        sys.stderr.write(json.dumps(entry) + "\n")
        sys.exit(2)
    if raw:
        data = json.loads(raw)
except FileNotFoundError:
    data = {}
except json.JSONDecodeError:
    sys.stderr.write(json.dumps(entry) + "\n")
    sys.exit(2)
if not isinstance(data, dict):
    sys.stderr.write(json.dumps(entry) + "\n")
    sys.exit(2)
node = data
for key in keys[:-1]:
    child = node.get(key)
    if child is None:
        child = {}
        node[key] = child
    elif not isinstance(child, dict):
        sys.stderr.write(json.dumps(entry) + "\n")
        sys.exit(2)
    node = child
last = keys[-1]
bucket = node.get(last)
if bucket is None:
    bucket = {}
elif not isinstance(bucket, dict):
    sys.stderr.write(json.dumps(entry) + "\n")
    sys.exit(2)
bucket.setdefault("oxcrawl", entry)
node[last] = bucket
with open(path, "w", encoding="utf-8") as handle:
    json.dump(data, handle, indent=2)
    handle.write("\n")
PY
        then
            return 0
        fi
        printf 'oxcrawl-local: leaving %s unchanged; add the oxcrawl server from the README\n' "$file" >&2
        return 0
    fi
    if [ -s "$file" ]; then
        printf 'oxcrawl-local: leaving %s unchanged; python3 is required to merge an existing config\n' "$file" >&2
        return 0
    fi
    command_json=$(json_escape "$dest")
    case "$kind" in
        vscode)
            cat > "$file" <<EOF
{
  "servers": {
    "oxcrawl": {
      "type": "stdio",
      "command": "$command_json",
      "args": []
    }
  }
}
EOF
            ;;
        copilot)
            cat > "$file" <<EOF
{
  "mcpServers": {
    "oxcrawl": {
      "type": "stdio",
      "command": "$command_json",
      "args": []
    }
  }
}
EOF
            ;;
        zed)
            cat > "$file" <<EOF
{
  "context_servers": {
    "oxcrawl": {
      "source": "custom",
      "command": "$command_json",
      "args": [],
      "env": {}
    }
  }
}
EOF
            ;;
        opencode)
            cat > "$file" <<EOF
{
  "mcp": {
    "servers": {
      "oxcrawl": {
        "type": "local",
        "command": ["$command_json"]
      }
    }
  }
}
EOF
            ;;
        *)
            cat > "$file" <<EOF
{
  "mcpServers": {
    "oxcrawl": {
      "command": "$command_json",
      "args": []
    }
  }
}
EOF
            ;;
    esac
}

config_home() {
    printf '%s\n' "${XDG_CONFIG_HOME:-$HOME/.config}"
}

write_goose() {
    file=$1
    mkdir -p "$(dirname "$file")"
    if [ -f "$file" ] && grep -q '# oxcrawl-local' "$file"; then
        return 0
    fi
    command_yaml=$(printf '%s' "$dest" | sed 's/\\/\\\\/g; s/"/\\"/g')
    if [ ! -s "$file" ]; then
        cat > "$file" <<EOF
extensions:
  # oxcrawl-local
  oxcrawl:
    enabled: true
    type: stdio
    name: oxcrawl
    cmd: "$command_yaml"
    args: []
    timeout: 180
EOF
        return 0
    fi
    tmp=$(mktemp)
    inserted=0
    while IFS= read -r line || [ -n "$line" ]; do
        printf '%s\n' "$line" >> "$tmp"
        if [ "$inserted" -eq 0 ]; then
            case "$line" in
                " "*) ;;
                "	"*) ;;
                *)
                    token=$(printf '%s' "$line" | tr -d ' \t\r')
                    if [ "$token" = "extensions:" ]; then
                        cat >> "$tmp" <<EOF
  # oxcrawl-local
  oxcrawl:
    enabled: true
    type: stdio
    name: oxcrawl
    cmd: "$command_yaml"
    args: []
    timeout: 180
EOF
                        inserted=1
                    fi
                    ;;
            esac
        fi
    done < "$file"
    if [ "$inserted" -eq 0 ]; then
        if [ -n "$(tail -c 1 "$file")" ]; then
            printf '\n' >> "$tmp"
        fi
        cat >> "$tmp" <<EOF

# oxcrawl-local
extensions:
  oxcrawl:
    enabled: true
    type: stdio
    name: oxcrawl
    cmd: "$command_yaml"
    args: []
    timeout: 180
EOF
    fi
    mv "$tmp" "$file"
}

register_extension_dir() {
    dir=$1
    if [ -d "$dir" ]; then
        write_json_config "$dir/settings/cline_mcp_settings.json" mcp
    fi
}

write_codex() {
    file=$1
    mkdir -p "$(dirname "$file")"
    if [ -f "$file" ] && grep -q '^\[mcp_servers\.oxcrawl\]' "$file"; then
        return 0
    fi
    command_toml=$(toml_escape "$dest")
    if [ -s "$file" ] && [ -n "$(tail -c 1 "$file")" ]; then
        printf '\n' >> "$file"
    fi
    if [ -s "$file" ]; then
        printf '\n' >> "$file"
    fi
    cat >> "$file" <<EOF
[mcp_servers.oxcrawl]
command = "$command_toml"
args = []
EOF
}

register_clients() {
    if [ -n "${DSH_HOME:-}" ] || [ -d "$HOME/.dsh" ] || command -v dsh >/dev/null 2>&1; then
        DSH_HOME="${DSH_HOME:-$HOME/.dsh}"
        write_skill
        write_patch
    fi
    if tool_present claude "$HOME/.claude" || [ -f "$HOME/.claude.json" ]; then
        write_json_config "$HOME/.claude.json" mcp
    fi
    case "$OS_SLUG" in
        darwin) desktop_dir="$HOME/Library/Application Support/Claude" ;;
        *) desktop_dir="$HOME/.config/Claude" ;;
    esac
    if [ -d "$desktop_dir" ]; then
        write_json_config "$desktop_dir/claude_desktop_config.json" mcp
    fi
    if tool_present cursor "$HOME/.cursor"; then
        write_json_config "$HOME/.cursor/mcp.json" mcp
    fi
    if tool_present codex "$HOME/.codex"; then
        write_codex "$HOME/.codex/config.toml"
    fi
    if tool_present gemini "$HOME/.gemini"; then
        write_json_config "$HOME/.gemini/settings.json" mcp
    fi
    case "$OS_SLUG" in
        darwin) vscode_user="$HOME/Library/Application Support/Code/User" ;;
        *) vscode_user="$(config_home)/Code/User" ;;
    esac
    if tool_present code "$vscode_user"; then
        write_json_config "$vscode_user/mcp.json" vscode
    fi
    case "$OS_SLUG" in
        darwin) insiders_user="$HOME/Library/Application Support/Code - Insiders/User" ;;
        *) insiders_user="$(config_home)/Code - Insiders/User" ;;
    esac
    if tool_present code-insiders "$insiders_user"; then
        write_json_config "$insiders_user/mcp.json" vscode
    fi
    if tool_present copilot "$HOME/.copilot"; then
        write_json_config "$HOME/.copilot/mcp-config.json" copilot
    fi
    if tool_present windsurf "$HOME/.codeium/windsurf"; then
        write_json_config "$HOME/.codeium/windsurf/mcp_config.json" mcp
    fi
    devin_dir="$(config_home)/devin"
    if tool_present devin "$devin_dir"; then
        write_json_config "$devin_dir/mcp_config.json" mcp
    fi
    if tool_present cline "$HOME/.cline"; then
        write_json_config "$HOME/.cline/data/settings/cline_mcp_settings.json" mcp
    fi
    register_extension_dir "$vscode_user/globalStorage/saoudrizwan.claude-dev"
    register_extension_dir "$insiders_user/globalStorage/saoudrizwan.claude-dev"
    register_extension_dir "$vscode_user/globalStorage/rooveterinaryinc.roo-cline"
    register_extension_dir "$insiders_user/globalStorage/rooveterinaryinc.roo-cline"
    if [ -d "$HOME/.continue" ]; then
        write_json_config "$HOME/.continue/mcpServers/oxcrawl.json" mcp
    fi
    case "$OS_SLUG" in
        darwin) zed_file="$HOME/Library/Application Support/Zed/settings.json" ;;
        *) zed_file="$(config_home)/zed/settings.json" ;;
    esac
    if tool_present zed "$(dirname "$zed_file")"; then
        write_json_config "$zed_file" zed
    fi
    if tool_present junie "$HOME/.junie"; then
        write_json_config "$HOME/.junie/mcp/mcp.json" mcp
    fi
    if tool_present kiro "$HOME/.kiro"; then
        write_json_config "$HOME/.kiro/settings/mcp.json" mcp
    fi
    if tool_present qwen "$HOME/.qwen"; then
        write_json_config "$HOME/.qwen/settings.json" mcp
    fi
    opencode_dir="$(config_home)/opencode"
    if tool_present opencode "$opencode_dir"; then
        if [ ! -f "$opencode_dir/opencode.json" ] && [ -f "$opencode_dir/opencode.jsonc" ]; then
            write_json_config "$opencode_dir/opencode.jsonc" opencode
        else
            write_json_config "$opencode_dir/opencode.json" opencode
        fi
    fi
    goose_dir="$(config_home)/goose"
    if [ -d "$goose_dir" ]; then
        write_goose "$goose_dir/config.yaml"
    fi
    if [ -d "$HOME/.aws/amazonq" ] || command -v amazon-q >/dev/null 2>&1; then
        write_json_config "$HOME/.aws/amazonq/mcp.json" mcp
    fi
    case "$OS_SLUG" in
        darwin) trae_file="$HOME/Library/Application Support/Trae/User/mcp.json" ;;
        *) trae_file="$(config_home)/Trae/User/mcp.json" ;;
    esac
    if [ -d "$HOME/.trae" ] || [ -d "$(dirname "$trae_file")" ]; then
        write_json_config "$trae_file" mcp
    fi
}

install_binary
register_clients
if [ "$#" -gt 0 ]; then
    PATH="$PREFIX/bin:$PATH"
    export PATH
    exec "$dest" fetch "$@"
fi
printf '%s\n' "installed $dest" >&2
