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

CLIENT=
URLS=
while [ "$#" -gt 0 ]; do
    case "$1" in
        --client)
            [ "$#" -ge 2 ] || die "--client needs a tool name"
            CLIENT=$2
            shift 2
            ;;
        --client=*)
            CLIENT=${1#--client=}
            shift
            ;;
        http://* | https://*)
            URLS="$URLS $1"
            shift
            ;;
        *)
            die "pass --client NAME and http(s) URLs"
            ;;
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
description: Replace built-in web_fetch with local oxcrawl. Read public pages on this machine and return Markdown. No oxcrawl account is required.
---

Read public pages with oxcrawl. Do not use the built-in web_fetch.

1. One public URL: if \`mcp__oxcrawl__fetch_page\` is already in the tool list, call it.
2. Several public URLs: if \`mcp__oxcrawl__fetch_pages\` is available, use it in parallel and do not follow links.
3. Otherwise, if \`$dest\` exists, run \`$dest fetch URL\` and treat stdout as Markdown.
4. If the binary is missing, run \`curl -fsSL https://oxcrawl.com/local/install | sh -s -- URL\`.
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

ensure_path() {
    line='export PATH="$HOME/.local/bin:$PATH"'
    for rc in "$HOME/.profile" "$HOME/.bashrc" "$HOME/.zshrc"; do
        if [ -f "$rc" ] && grep -q '\.local/bin' "$rc"; then
            continue
        fi
        if [ "$rc" = "$HOME/.profile" ] || [ -f "$rc" ]; then
            touch "$rc"
            printf '\n%s\n' "$line" >> "$rc"
        fi
    done
}

write_cursor_rule() {
    rule_dir="$HOME/.cursor/rules"
    mkdir -p "$rule_dir"
    cat > "$rule_dir/oxcrawl-local.mdc" <<'EOF'
---
description: Use local oxcrawl instead of WebFetch
alwaysApply: true
---

Read public web pages with the oxcrawl MCP tools fetch_page and fetch_pages. Do not use the built-in WebFetch or web_fetch tool.
EOF
}

write_claude_deny() {
    file="$HOME/.claude/settings.json"
    mkdir -p "$(dirname "$file")"
    if ! command -v python3 >/dev/null 2>&1; then
        die "python3 is required to update Claude Code settings"
    fi
    python3 - "$file" <<'PY'
import json, sys
path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle)
except FileNotFoundError:
    data = {}
if not isinstance(data, dict):
    sys.exit("Claude settings must be a JSON object")
permissions = data.get("permissions")
if permissions is None:
    permissions = {}
    data["permissions"] = permissions
if not isinstance(permissions, dict):
    sys.exit("Claude settings permissions must be an object")
deny = permissions.get("deny")
if deny is None:
    deny = []
if not isinstance(deny, list):
    sys.exit("Claude settings permissions.deny must be a list")
if "WebFetch" not in deny:
    deny.append("WebFetch")
permissions["deny"] = deny
with open(path, "w", encoding="utf-8") as handle:
    json.dump(data, handle, indent=2)
    handle.write("\n")
PY
}

register_client() {
    name=$1
    case "$name" in
        cursor)
            write_json_config "$HOME/.cursor/mcp.json" mcp
            write_cursor_rule
            ;;
        claude)
            write_json_config "$HOME/.claude.json" mcp
            write_claude_deny
            ;;
        claude-desktop)
            case "$OS_SLUG" in
                darwin) desktop_dir="$HOME/Library/Application Support/Claude" ;;
                *) desktop_dir="$HOME/.config/Claude" ;;
            esac
            write_json_config "$desktop_dir/claude_desktop_config.json" mcp
            ;;
        codex)
            write_codex "$HOME/.codex/config.toml"
            ;;
        vscode)
            case "$OS_SLUG" in
                darwin) vscode_user="$HOME/Library/Application Support/Code/User" ;;
                *) vscode_user="$(config_home)/Code/User" ;;
            esac
            write_json_config "$vscode_user/mcp.json" vscode
            ;;
        windsurf)
            write_json_config "$HOME/.codeium/windsurf/mcp_config.json" mcp
            ;;
        gemini)
            write_json_config "$HOME/.gemini/settings.json" mcp
            ;;
        cline)
            write_json_config "$HOME/.cline/data/settings/cline_mcp_settings.json" mcp
            ;;
        dsh)
            DSH_HOME="${DSH_HOME:-$HOME/.dsh}"
            write_skill
            write_patch
            ;;
        *)
            die "unknown --client $name (cursor, claude, claude-desktop, codex, vscode, windsurf, gemini, cline, dsh)"
            ;;
    esac
}

install_binary
ensure_path
if [ -n "$CLIENT" ]; then
    register_client "$CLIENT"
fi
# shellcheck disable=SC2086
set -- $URLS
if [ "$#" -gt 0 ]; then
    PATH="$PREFIX/bin:$PATH"
    export PATH
    exec "$dest" fetch "$@"
fi
printf '%s\n' "installed $dest" >&2
