"""Crawl the blog.ffgan.com sitemap with crawl4ai.

Stdout is reserved for one `CRAWL4AI_JSON ` line. Library logs go to stderr.
"""

import asyncio
import json
import os
import statistics
import sys

os.environ.setdefault("CRAWL4AI_NO_CLOUD_NOTICE", "1")
REAL_STDOUT = sys.stdout
sys.stdout = sys.stderr

from crawl4ai import (  # noqa: E402
    AsyncWebCrawler,
    BFSDeepCrawlStrategy,
    CacheMode,
    CrawlerRunConfig,
    HTTPCrawlerConfig,
)
from crawl4ai.async_crawler_strategy import AsyncHTTPCrawlerStrategy  # noqa: E402
from crawl4ai.__version__ import __version__ as CRAWL4AI_VERSION  # noqa: E402


def flatten(value):
    if type(value).__name__ == "CrawlResultContainer" or isinstance(value, list):
        return list(value)
    return [value]


def markdown_text(result):
    markdown = getattr(result, "markdown", None)
    raw = getattr(markdown, "raw_markdown", None)
    if raw:
        return raw
    return "" if markdown is None else str(markdown)


def cjk(text):
    return sum(1 for ch in text if "\u4e00" <= ch <= "\u9fff")


def page_row(result, wall_ms, include_md=False):
    md = markdown_text(result)
    metadata = getattr(result, "metadata", None) or {}
    title = metadata.get("title") if isinstance(metadata, dict) else ""
    row = {
        "url": result.url or "",
        "final_url": getattr(result, "redirected_url", None) or result.url or "",
        "ok": bool(result.success),
        "status": result.status_code,
        "error": (result.error_message or "")[:300],
        "wall_ms": round(wall_ms, 3),
        "html_bytes": len((result.html or "").encode("utf-8", "replace")),
        "markdown_chars": len(md),
        "cjk": cjk(md),
        "title": title or "",
    }
    if include_md:
        row["markdown"] = md
    return row


def run_config(deep=False, expect_pages=80):
    kwargs = dict(
        cache_mode=CacheMode.BYPASS,
        check_robots_txt=True,
        verbose=False,
        delay_before_return_html=0,
        mean_delay=0,
        max_range=0,
        semaphore_count=5,
        page_timeout=20000,
        word_count_threshold=0,
    )
    if deep:
        kwargs["deep_crawl_strategy"] = BFSDeepCrawlStrategy(
            max_depth=3,
            include_external=False,
            max_pages=expect_pages,
        )
    return CrawlerRunConfig(**kwargs)


async def timed(coro):
    loop = asyncio.get_running_loop()
    started = loop.time()
    value = await coro
    return (loop.time() - started) * 1000.0, value


def median(values):
    return statistics.median(values) if values else 0.0


async def main():
    spec = json.loads(sys.stdin.read())
    urls = spec["urls"]
    ua = spec["ua"]
    strategy = AsyncHTTPCrawlerStrategy(
        browser_config=HTTPCrawlerConfig(verify_ssl=True, headers={"User-Agent": ua})
    )
    async with AsyncWebCrawler(crawler_strategy=strategy, verbose=False) as crawler:
        cfg = run_config()
        print("warmup crawl4ai", file=sys.stderr)
        await crawler.arun(spec["home"], config=cfg)
        runs = []
        for pass_no in range(2):
            print(f"crawl4ai sequential {pass_no}", file=sys.stderr)
            pages = []
            for url in urls:
                elapsed, value = await timed(crawler.arun(url, config=cfg))
                pages.append(
                    page_row(
                        flatten(value)[0],
                        elapsed,
                        include_md=bool(os.environ.get("CRAWL4RS_SITE_OUT")),
                    )
                )
            runs.append(pages)
        sequential = []
        for index, url in enumerate(urls):
            samples = [run[index]["wall_ms"] for run in runs]
            sequential.append(
                {
                    "url": url,
                    "median_ms": median(samples),
                    "samples_ms": samples,
                    "page": runs[-1][index],
                }
            )
        batch_ms = []
        batch_pages = []
        for pass_no in range(2):
            print(f"crawl4ai batch {pass_no}", file=sys.stderr)
            elapsed, value = await timed(crawler.arun_many(urls, config=cfg))
            batch_ms.append(round(elapsed, 3))
            batch_pages = [page_row(page, 0.0) for page in flatten(value)]
        print("crawl4ai deep", file=sys.stderr)
        elapsed, value = await timed(
            crawler.arun(spec["home"], config=run_config(deep=True, expect_pages=spec["deep_pages"]))
        )
        deep_pages = [page_row(page, 0.0) for page in flatten(value)]
    report = {
        "version": CRAWL4AI_VERSION,
        "sequential": sequential,
        "batch_ms": batch_ms,
        "batch_pages": batch_pages,
        "deep_ms": round(elapsed, 3),
        "deep_pages": deep_pages,
    }
    REAL_STDOUT.write("CRAWL4AI_JSON " + json.dumps(report) + "\n")
    REAL_STDOUT.flush()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as err:
        REAL_STDOUT.write(
            "CRAWL4AI_JSON " + json.dumps({"version": "", "error": str(err)}) + "\n"
        )
        REAL_STDOUT.flush()
        raise
