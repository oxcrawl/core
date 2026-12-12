#!/usr/bin/env python3
"""Time oxcrawl-local against fetch tools installed on this machine.

Each URL is warmed up once, then timed twice. The recorded latency is the
upper median, matching oxcrawl-deepseek. oxcrawl-local is the release CLI.
The warmup fetch starts the resident crawler; timed fetches reuse it. dsh is
its default web_fetch: the http provider plus the tool's markdown, kept in
one process the way the tool stays loaded inside dsh. Crawl4AI is included
when a Python environment can import it, using the HTTP settings from
scripts/crawl4ai_compare.py. DeepSeek
Fetch runs only when dsh's web_fetch cannot and DEEPSEEK_API_KEY is already
set; that API is billed.
"""

import json
import os
import selectors
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
URLS = (
    "https://news.ycombinator.com/",
    "https://github.com/",
    "https://en.wikipedia.org/wiki/Main_Page",
    "https://stackoverflow.com/",
    "https://www.bbc.com/news",
)
PAGE_TIMEOUT_S = 90


def median_high(values):
    ordered = sorted(values)
    return ordered[len(ordered) // 2]


def pick(samples, mid):
    def rank(sample):
        return (0 if sample["ok"] else 1, abs(sample["ms"] - mid))

    return min(samples, key=rank)


def finish(samples, url):
    mid = median_high(sample["ms"] for sample in samples)
    chosen = pick(samples, mid)
    return {**chosen, "ms": mid, "url": url}


def host_line():
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    uname = subprocess.run(["uname", "-srm"], check=False, capture_output=True, text=True)
    kernel = uname.stdout.strip() or "unknown"
    return f"{kernel}; {cpu}"


def oxcrawl_user_agent(binary):
    proc = subprocess.run([str(binary), "--version"], check=False, capture_output=True, text=True)
    version = proc.stdout.strip().split()[-1] if proc.stdout.strip() else "0.0.0"
    return f"oxcrawl/{version} (+https://github.com/oxcrawl/core)"


def run_timed(command, timeout):
    started = time.perf_counter()
    try:
        proc = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout or ""
        if isinstance(stdout, bytes):
            stdout = stdout.decode("utf-8", "replace")
        return {
            "ms": (time.perf_counter() - started) * 1000.0,
            "ok": False,
            "chars": 0,
            "error": "timeout",
            "stdout": stdout,
        }
    text = proc.stdout[:-1] if proc.stdout.endswith("\n") else proc.stdout
    ok = proc.returncode == 0 and text.strip() != ""
    error = ""
    if not ok:
        err = proc.stderr.strip().splitlines()
        error = err[-1] if err else f"exit {proc.returncode}"
    return {
        "ms": (time.perf_counter() - started) * 1000.0,
        "ok": ok,
        "chars": len(text),
        "error": error[:300],
        "stdout": text,
    }


def time_oxcrawl(binary):
    rows = []
    for url in URLS:
        run_timed([str(binary), "fetch", url], PAGE_TIMEOUT_S)
        samples = [run_timed([str(binary), "fetch", url], PAGE_TIMEOUT_S) for _ in range(2)]
        rows.append(finish(samples, url))
    return rows


def dsh_layout():
    dsh = shutil.which("dsh")
    if not dsh:
        return None
    root = Path(dsh).resolve().parent.parent
    base = root / "lib/node_modules/@deepseek-ai/dsh/node_modules/@deepseek-ai"
    http_pkg = base / "dsh-web-fetch-http"
    tool_pkg = base / "dsh-tool-web"
    if not (http_pkg / "lib/index.js").is_file() or not (tool_pkg / "lib/index.js").is_file():
        return None
    node = "/usr/bin/node-24" if Path("/usr/bin/node-24").is_file() else shutil.which("node")
    if not node:
        return None
    return {"node": node, "http": http_pkg, "tool": tool_pkg, "dsh": dsh}


class DshFetch:
    def __init__(self, layout):
        env = os.environ.copy()
        env["DSH_FETCH_HTTP"] = str(layout["http"])
        env["DSH_TOOL_WEB"] = str(layout["tool"])
        self.proc = subprocess.Popen(
            [layout["node"], str(ROOT / "crates/bench/quality/dsh_web_fetch.mjs")],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.proc.stdout, selectors.EVENT_READ)

    def close(self):
        if self.proc.poll() is None:
            self.proc.stdin.close()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.selector.close()

    def _line(self):
        if not self.selector.select(PAGE_TIMEOUT_S):
            raise TimeoutError("dsh web_fetch timed out")
        line = self.proc.stdout.readline()
        if line == "":
            err = self.proc.stderr.read()
            raise RuntimeError(err.strip() or "dsh web_fetch exited")
        return json.loads(line)

    def call(self, op, url):
        self.proc.stdin.write(f"{op} {url}\n")
        self.proc.stdin.flush()
        if op == "warmup":
            return None
        payload = self._line()
        return {
            "ms": float(payload.get("ms") or 0),
            "ok": bool(payload.get("ok")),
            "chars": int(payload.get("chars") or 0),
            "error": str(payload.get("error") or "")[:300],
        }

    def time_urls(self):
        rows = []
        for url in URLS:
            self.call("warmup", url)
            samples = [self.call("time", url) for _ in range(2)]
            rows.append(finish(samples, url))
        return rows


def crawl4ai_python():
    candidates = []
    chosen = os.environ.get("CRAWL4AI_PYTHON")
    if chosen:
        candidates.append(chosen)
    candidates.append(sys.executable)
    cache = Path.home() / ".cache/crawl4ai-venv/bin/python"
    if cache.is_file():
        candidates.append(str(cache))
    for candidate in candidates:
        proc = subprocess.run(
            [candidate, "-c", "import crawl4ai"],
            check=False,
            capture_output=True,
            text=True,
        )
        if proc.returncode == 0:
            return candidate
    return None


CRAWL4AI_WORKER = r"""
import asyncio, json, os, sys, time
os.environ.setdefault("CRAWL4AI_NO_CLOUD_NOTICE", "1")
real_stdout = sys.stdout
sys.stdout = sys.stderr
from crawl4ai import AsyncWebCrawler, CacheMode, CrawlerRunConfig, HTTPCrawlerConfig
from crawl4ai.async_crawler_strategy import AsyncHTTPCrawlerStrategy

def markdown_text(result):
    markdown = getattr(result, "markdown", None)
    raw = getattr(markdown, "raw_markdown", None)
    if raw:
        return raw
    return "" if markdown is None else str(markdown)

def flatten(value):
    if type(value).__name__ == "CrawlResultContainer" or isinstance(value, list):
        return list(value)
    return [value]

async def once(crawler, cfg, url):
    started = time.perf_counter()
    try:
        value = await crawler.arun(url, config=cfg)
    except Exception as err:
        return {"ms": (time.perf_counter() - started) * 1000.0, "ok": False, "chars": 0, "error": str(err)[:300]}
    pages = flatten(value)
    text = "\n".join(markdown_text(page) for page in pages)
    ok = bool(pages) and all(page.success for page in pages) and text.strip() != ""
    errors = [page.error_message for page in pages if not page.success and page.error_message]
    return {
        "ms": (time.perf_counter() - started) * 1000.0,
        "ok": ok,
        "chars": len(text),
        "error": "" if ok else "; ".join(errors)[:300],
    }

async def main():
    spec = json.loads(sys.stdin.read())
    strategy = AsyncHTTPCrawlerStrategy(
        browser_config=HTTPCrawlerConfig(verify_ssl=True, headers={"User-Agent": spec["ua"]})
    )
    cfg = CrawlerRunConfig(
        cache_mode=CacheMode.BYPASS,
        check_robots_txt=False,
        verbose=False,
        delay_before_return_html=0,
        mean_delay=0,
        max_range=0,
        semaphore_count=8,
        page_timeout=30000,
        word_count_threshold=0,
    )
    rows = []
    async with AsyncWebCrawler(crawler_strategy=strategy, verbose=False) as crawler:
        for url in spec["urls"]:
            await once(crawler, cfg, url)
            samples = [await once(crawler, cfg, url) for _ in range(2)]
            rows.append({"url": url, "samples": samples})
    real_stdout.write(json.dumps(rows) + "\n")

asyncio.run(main())
"""


def time_crawl4ai(python, user_agent):
    spec = json.dumps({"ua": user_agent, "urls": list(URLS)})
    proc = subprocess.run(
        [python, "-c", CRAWL4AI_WORKER],
        input=spec,
        check=False,
        capture_output=True,
        text=True,
        timeout=PAGE_TIMEOUT_S * len(URLS) * 3,
    )
    if proc.returncode != 0:
        tail = proc.stderr.strip().splitlines()
        raise RuntimeError(tail[-1] if tail else f"crawl4ai exit {proc.returncode}")
    line = proc.stdout.strip().splitlines()[-1]
    rows = []
    for item in json.loads(line):
        rows.append(finish(item["samples"], item["url"]))
    return rows


def summarize(name, rows):
    times = [row["ms"] for row in rows]
    return {
        "name": name,
        "median_ms": median_high(times),
        "chars": sum(row["chars"] for row in rows),
        "ok": sum(1 for row in rows if row["ok"]),
        "pages": len(rows),
        "total_ms": sum(times),
        "rows": rows,
    }


def ratio(other, base):
    if base <= 0 or other <= 0:
        return "n/a"
    return f"{other / base:.2f}x"


def render(tools, notes):
    lines = [
        f"date: {time.strftime('%Y-%m-%d')}",
        f"host: {host_line()}",
        "urls:",
    ]
    lines.extend(f"  {url}" for url in URLS)
    lines.append("protocol: one warmup fetch, then two timed fetches; latency is the upper median")
    lines.append("oxcrawl-local: release CLI reuses a resident crawler after warmup; robots.txt is not fetched")
    lines.append("dsh web_fetch: default http provider plus tool markdown, in-process after the provider loads")
    lines.extend(notes)
    lines.append("")
    lines.append("| Tool | Median latency | Markdown chars | Success | Time / oxcrawl-local |")
    lines.append("| --- | ---: | ---: | ---: | ---: |")
    base = tools[0]["total_ms"]
    for tool in tools:
        lines.append(
            "| {name} | {median:.1f} ms | {chars} | {ok}/{pages} | {ratio} |".format(
                name=tool["name"],
                median=tool["median_ms"],
                chars=tool["chars"],
                ok=tool["ok"],
                pages=tool["pages"],
                ratio=ratio(tool["total_ms"], base),
            )
        )
    lines.append("")
    for tool in tools:
        lines.append(f"## {tool['name']}")
        for row in tool["rows"]:
            mark = "ok" if row["ok"] else "fail"
            extra = f"  {row['error']}" if row["error"] else ""
            lines.append(f"{row['url']}  {row['ms']:.1f} ms  {row['chars']} chars  {mark}{extra}")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def main():
    binary = ROOT / "target/release/oxcrawl-local"
    if len(sys.argv) > 1:
        binary = Path(sys.argv[1])
    if not binary.is_file():
        sys.stderr.write(f"missing {binary}\n")
        return 1
    notes = []
    tools = [summarize("oxcrawl-local", time_oxcrawl(binary))]

    layout = dsh_layout()
    if layout is None:
        notes.append("dsh: not installed, or its web_fetch packages were not found")
        if os.environ.get("DEEPSEEK_API_KEY"):
            notes.append("DEEPSEEK_API_KEY is set; run oxcrawl-deepseek --report for the billed Fetch API")
        else:
            notes.append("DEEPSEEK_API_KEY is unset; DeepSeek Fetch was not called")
    else:
        worker = None
        try:
            worker = DshFetch(layout)
            tools.append(summarize("dsh web_fetch", worker.time_urls()))
        except (OSError, RuntimeError, TimeoutError, json.JSONDecodeError) as exc:
            notes.append(f"dsh web_fetch: {exc}")
            if os.environ.get("DEEPSEEK_API_KEY"):
                notes.append("DEEPSEEK_API_KEY is set; run oxcrawl-deepseek --report for the billed Fetch API")
            else:
                notes.append("DEEPSEEK_API_KEY is unset; DeepSeek Fetch was not called")
        finally:
            if worker is not None:
                worker.close()

    python = crawl4ai_python()
    if python is None:
        notes.append("Crawl4AI: no Python environment imported crawl4ai")
    else:
        try:
            tools.append(summarize("Crawl4AI", time_crawl4ai(python, oxcrawl_user_agent(binary))))
        except (OSError, RuntimeError, json.JSONDecodeError, subprocess.TimeoutExpired) as exc:
            notes.append(f"Crawl4AI: {exc}")

    report = render(tools, notes)
    out = ROOT / "crates/bench/quality/fetch-tools.txt"
    out.write_text(report, encoding="utf-8")
    sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        raise SystemExit(130)
