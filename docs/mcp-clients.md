# MCP clients

`oxcrawl-local` with no arguments speaks MCP on stdio. `fetch_page` fetches one URL. `fetch_pages` fetches many URLs in parallel and does not follow links. `crawl_site` follows same-host links and `sitemap.xml` from one URL.

The installer writes the absolute path it installed. The snippets below use `~/.local/bin/oxcrawl-local` (`oxcrawl-local.exe` on Windows). Replace that path with the installed binary.

dsh, `~/.dsh/cordis.patch.yml` (only when that file is a list or empty; an existing `mcp-oxcrawl` entry is left in place):

```yaml
- id: mcp-oxcrawl
  name: '@deepseek-ai/dsh-mcp-client'
  config:
    serverName: oxcrawl
    transport: stdio
    command: '/home/you/.local/bin/oxcrawl-local'
    toolCallTimeoutMs: 120000
```

Claude Code, `~/.claude.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

Claude Desktop, `claude_desktop_config.json` under `~/Library/Application Support/Claude` (macOS), `%APPDATA%\Claude` (Windows), or `~/.config/Claude` (Linux):

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

Cursor, `~/.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

Codex, `~/.codex/config.toml`:

```toml
[mcp_servers.oxcrawl]
command = "/home/you/.local/bin/oxcrawl-local"
args = []
```

Gemini CLI, `~/.gemini/settings.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

VS Code, user `mcp.json` (`~/.config/Code/User/mcp.json` on Linux, `~/Library/Application Support/Code/User/mcp.json` on macOS, `%APPDATA%\Code\User\mcp.json` on Windows):

```json
{
  "servers": {
    "oxcrawl": {
      "type": "stdio",
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```

GitHub Copilot CLI, `~/.copilot/mcp-config.json`:

```json
{
  "mcpServers": {
    "oxcrawl": {
      "type": "stdio",
      "command": "/home/you/.local/bin/oxcrawl-local",
      "args": []
    }
  }
}
```
