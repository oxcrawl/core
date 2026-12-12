#!/usr/bin/env python3
"""Build the oxcrawl.github.io documentation site from this repository."""

from __future__ import annotations

import argparse
import html
import posixpath
import re
import shutil
from pathlib import Path

import markdown

ROOT_PAGES = [
    ("README.md", "/", "Install", "Use"),
    ("docs/lan.md", "/lan/", "LAN", "Use"),
    ("docs/architecture.md", "/architecture/", "Architecture", "Use"),
    ("docs/mcp-clients.md", "/mcp-clients/", "MCP clients", "Use"),
    ("CONTRIBUTING.md", "/contributing/", "Contributing", "Project"),
    ("SECURITY.md", "/security/", "Security", "Project"),
    ("GOVERNANCE.md", "/governance/", "Governance", "Project"),
    ("CODE_OF_CONDUCT.md", "/code-of-conduct/", "Code of conduct", "Project"),
    ("MAINTAINERS.md", "/maintainers/", "Maintainers", "Project"),
    ("ADOPTERS.md", "/adopters/", "Adopters", "Project"),
    ("ROADMAP.md", "/roadmap/", "Roadmap", "Project"),
    ("docs/cncf/sandbox-proposal.md", "/cncf/", "CNCF draft", "Project"),
    ("docs/crawling-semantics.md", "/crawling-semantics/", "Crawling semantics", "Reference"),
    ("docs/content-quality.md", "/content-quality/", "Content quality", "Reference"),
    ("docs/rendered-text.md", "/rendered-text/", "Rendered text", "Reference"),
    ("docs/request-signing.md", "/request-signing/", "Request signing", "Reference"),
    ("docs/io-migration.md", "/io-migration/", "I/O migration", "Reference"),
    ("docs/local-admit-rpc.md", "/local-admit-rpc/", "Local admit RPC", "Reference"),
    ("docs/native-source.md", "/native-source/", "Native source", "Reference"),
    ("deploy/CRAWLER_POLICY.md", "/crawler-policy/", "Crawler policy", "Reference"),
]

GITHUB_BLOB = "https://github.com/oxcrawl/core/blob/main/"
MERMAID = re.compile(r"```mermaid\n(.*?)```", re.DOTALL)
LINK = re.compile(r"(?<!!)\[([^\]]+)\]\(([^)\s]+)\)")


def github_slug(value: str, separator: str) -> str:
    text = value.strip().lower()
    text = re.sub(r"[^\w\s-]", "", text, flags=re.UNICODE)
    text = re.sub(r"[\s_]+", separator, text).strip(separator)
    return text


def page_by_source() -> dict[str, str]:
    return {source: url for source, url, _label, _group in ROOT_PAGES}


def rewrite_links(source: str, text: str, pages: dict[str, str]) -> str:
    base = posixpath.dirname(source)

    def replace(match: re.Match[str]) -> str:
        label, target = match.group(1), match.group(2)
        if target.startswith(("http://", "https://", "mailto:", "#")):
            return match.group(0)
        path, sep, anchor = target.partition("#")
        if not path:
            return match.group(0)
        resolved = posixpath.normpath(posixpath.join(base, path))
        if resolved in pages:
            url = pages[resolved]
        else:
            url = GITHUB_BLOB + resolved
        if sep:
            url = f"{url}#{anchor}"
        return f"[{label}]({url})"

    return LINK.sub(replace, text)


def render_markdown(text: str) -> str:
    text = MERMAID.sub(
        lambda match: "\n<div class=\"mermaid\">\n"
        + html.escape(match.group(1).strip())
        + "\n</div>\n",
        text,
    )
    return markdown.markdown(
        text,
        extensions=["tables", "fenced_code", "sane_lists", "toc"],
        extension_configs={"toc": {"slugify": github_slug, "permalink": False}},
    )


def nav(current: str) -> str:
    groups: dict[str, list[str]] = {}
    for _source, url, label, group in ROOT_PAGES:
        current_attr = ' aria-current="page"' if url == current else ""
        groups.setdefault(group, []).append(
            f'<li><a href="{html.escape(url)}"{current_attr}>{html.escape(label)}</a></li>'
        )
    parts = [
        '<a class="brand" href="/">oxcrawl</a>',
        '<p class="site">Documentation</p>',
    ]
    for group, items in groups.items():
        parts.append(f"<h2>{html.escape(group)}</h2><ul>{''.join(items)}</ul>")
    return "\n".join(parts)


def document(title: str, current: str, body: str) -> str:
    safe_title = html.escape(title)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{safe_title} · oxcrawl</title>
  <meta name="description" content="Documentation for the oxcrawl open-source crawler. Local and LAN installs.">
  <link rel="stylesheet" href="/assets/site.css">
</head>
<body>
  <a class="skip" href="#content">Skip to content</a>
  <div class="layout">
    <nav class="nav" aria-label="Documentation">{nav(current)}</nav>
    <main class="content" id="content">
      <article>
{body}
      </article>
      <footer class="site">
        <p>Apache-2.0. Source and releases are in <a href="https://github.com/oxcrawl/core">oxcrawl/core</a>. This site is the project documentation. The hosted product at oxcrawl.com is separate.</p>
      </footer>
    </main>
  </div>
  <script type="module">
    import mermaid from "https://cdn.jsdelivr.net/npm/mermaid@11.4.1/dist/mermaid.esm.min.mjs";
    mermaid.initialize({{ startOnLoad: true, theme: "neutral", securityLevel: "strict" }});
  </script>
</body>
</html>
"""


def title_of(text: str, fallback: str) -> str:
    for line in text.splitlines():
        if line.startswith("# "):
            return line[2:].strip()
    return fallback


def build(root: Path, output: Path) -> None:
    pages = page_by_source()
    if output.exists():
        shutil.rmtree(output)
    output.mkdir(parents=True)
    assets = output / "assets"
    assets.mkdir()
    shutil.copyfile(root / "docs-site" / "site.css", assets / "site.css")
    for source, url, label, _group in ROOT_PAGES:
        path = root / source
        raw = path.read_text(encoding="utf-8")
        body = render_markdown(rewrite_links(source, raw, pages))
        page = document(title_of(raw, label), url, body)
        if url == "/":
            dest = output / "index.html"
        else:
            dest = output / url.strip("/") / "index.html"
            dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(page, encoding="utf-8")
    (output / "404.html").write_text(
        document("Not found", "", "<h1>Not found</h1><p>That page is not in this documentation.</p>"),
        encoding="utf-8",
    )
    (output / ".nojekyll").write_text("", encoding="utf-8")
    (output / "README.md").write_text(
        "Generated from https://github.com/oxcrawl/core. The site is https://oxcrawl.github.io/.\n",
        encoding="utf-8",
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    build(args.root.resolve(), args.output.resolve())


if __name__ == "__main__":
    main()
